package main

import (
	"maps"
	"testing"
)

func TestParsePeers(t *testing.T) {
	tests := []struct {
		in      string
		want    map[uint64]string
		wantErr bool
	}{
		{"1=http://a:2380", map[uint64]string{1: "http://a:2380"}, false},
		{"1=http://a:2380, 2=http://b:2380,", map[uint64]string{1: "http://a:2380", 2: "http://b:2380"}, false},
		{"", nil, true},
		{"1", nil, true},
		{"1=", nil, true},
		{"x=http://a", nil, true},
		{"0=http://a", nil, true},
		{"1=http://a,1=http://b", nil, true},
	}
	for _, tc := range tests {
		got, err := parsePeers(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("%q: err = %v", tc.in, err)
			continue
		}
		if !tc.wantErr && !maps.Equal(got, tc.want) {
			t.Errorf("%q = %v, want %v", tc.in, got, tc.want)
		}
	}
}
