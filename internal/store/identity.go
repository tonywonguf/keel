package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tonywonguf/keel/internal/disk"
)

// A pod that joins knows its address and not its raft id, because an id is used
// one time and an address many times. So it asks the cluster for the member
// with its address, and keeps the answer in its data directory.
const (
	membersPath = "/raft/members"
	idFile      = "member-id"
)

func (n *Node) serveMembers(w http.ResponseWriter, _ *http.Request) {
	members, err := n.members()
	answer(w, members, err)
}

// MemberID returns the raft id of the member with the address self. It asks the
// members at peers until one knows it.
func MemberID(ctx context.Context, dataDir string, peers []string, self string) (uint64, error) {
	dir, err := disk.OS(dataDir)
	if err != nil {
		return 0, err
	}
	b, err := dir.ReadDisk(idFile)
	if err == nil {
		// After a power loss the file can be there without its content. Then
		// there is no log either, and the question is asked again.
		if id, err := strconv.ParseUint(strings.TrimRight(string(b), "\n\x00"), 10, 64); err == nil {
			return id, nil
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 0, err
	}
	if names, err := dir.List(); err != nil || slices.ContainsFunc(names, func(s string) bool { return strings.HasPrefix(s, "wal-") }) {
		return 0, errors.Join(err, fmt.Errorf("%w: %s has a log and no file %s", ErrInvalid, dataDir, idFile))
	}
	for i := 0; ; i++ {
		id, err := askID(ctx, peers[i%len(peers)], self)
		if id > 0 {
			return id, writeID(dir, id)
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("no member has the address %s: %w: %w", self, ctx.Err(), err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func askID(ctx context.Context, peer, self string) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second) // more than the server takes
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, peer+membersPath, nil)
	if err != nil {
		return 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("%s: %s", peer, resp.Status)
	}
	var members []Member
	if err := json.NewDecoder(resp.Body).Decode(&members); err != nil {
		return 0, err
	}
	for _, m := range members {
		if m.PeerURL == self {
			return m.ID, nil
		}
	}
	return 0, fmt.Errorf("%s knows only %v", peer, members)
}

func writeID(dir disk.FS, id uint64) error {
	f, err := dir.Create(idFile)
	if err != nil {
		return err
	}
	_, err = f.WriteAt(fmt.Appendf(nil, "%d\n", id), 0)
	return errors.Join(err, f.Sync(), f.Close(), dir.SyncDir())
}
