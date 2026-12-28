package lsm

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/tonywonguf/keel/internal/disk"
)

func benchTree(b *testing.B, n int) (*Tree, []string) {
	fs, err := disk.OS(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	tree, err := Open(fs, nil, Options{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(tree.Close)
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%012d", rand.Uint64N(1e12))
	}
	value := []byte(strings.Repeat("v", 256))
	for i, k := range keys {
		tree.Put(k, value, uint64(i+1))
	}
	return tree, keys
}

func BenchmarkPut(b *testing.B) {
	tree, _ := benchTree(b, 0)
	value := []byte(strings.Repeat("v", 256))
	for i := 0; b.Loop(); i++ {
		if i%200000 == 0 {
			tree.mem = newMemtable()
		}
		tree.Put(fmt.Sprintf("key-%012d", rand.Uint64N(1e12)), value, uint64(i+1))
	}
}

func BenchmarkGet(b *testing.B) {
	for _, where := range []string{"memory", "table"} {
		b.Run(where, func(b *testing.B) {
			tree, keys := benchTree(b, 200000)
			if where == "table" {
				tree.Freeze()
				j := tree.NextJob()
				if err := j.Run(); err != nil {
					b.Fatal(err)
				}
				tree.Install(j)
			}
			v := tree.View(uint64(len(keys)))
			defer v.Release()
			b.ResetTimer()
			b.RunParallel(func(p *testing.PB) {
				for p.Next() {
					if _, ok, err := v.Get(keys[rand.IntN(len(keys))]); !ok || err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

// BenchmarkMerge reports the speed of a merge of level 0.
func BenchmarkMerge(b *testing.B) {
	for b.Loop() {
		b.StopTimer()
		tree, _ := benchTree(b, 0)
		value := []byte(strings.Repeat("v", 256))
		seq := uint64(0)
		for range level0Full {
			for range 50000 {
				seq++
				tree.Put(fmt.Sprintf("key-%012d", rand.Uint64N(1e12)), value, seq)
			}
			tree.Freeze()
			j := tree.NextJob()
			if err := j.Run(); err != nil {
				b.Fatal(err)
			}
			tree.Install(j)
		}
		b.StartTimer()
		j := tree.NextJob()
		if err := j.Run(); err != nil {
			b.Fatal(err)
		}
		b.SetBytes(j.Written())
		tree.Install(j)
	}
}
