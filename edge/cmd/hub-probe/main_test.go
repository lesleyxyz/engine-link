package main

import (
	"io"
	"testing"
)

func TestCheckPages(t *testing.T) {
	for _, tc := range []struct {
		pages []int
		rows  int
		ok    bool
	}{
		{nil, 0, true},
		{[]int{0}, 0, true},
		{[]int{25, 25, 10}, 60, true},
		{[]int{25}, 25, true},
		{[]int{7}, 7, true},
		{[]int{25, 10, 25}, 60, false},
		{[]int{60}, 60, false},
		{[]int{25, 25, 0}, 50, false},
		{[]int{20, 20}, 40, false},
	} {
		if err := checkPages(tc.pages, tc.rows); (err == nil) != tc.ok {
			t.Errorf("checkPages(%v, %d) = %v, want ok %v", tc.pages, tc.rows, err, tc.ok)
		}
	}
}

func TestParseTrackID(t *testing.T) {
	n, uuid, err := parseTrackID("4182 5fe8f859-5b7b-4884-a459-ee28e0a8afef")
	if err != nil || n != 4182 || uuid != "5fe8f859-5b7b-4884-a459-ee28e0a8afef" {
		t.Fatalf("got %d %q %v", n, uuid, err)
	}
	for _, bad := range []string{"", "4182", "x 5fe8f859-5b7b-4884-a459-ee28e0a8afef", "0 5fe8f859-5b7b-4884-a459-ee28e0a8afef", "1 short"} {
		if _, _, err := parseTrackID(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestMatchedSkipsTheResyncPair(t *testing.T) {
	resync := []eventRow{{Kind: "hierarchy"}, {Kind: "content"}}
	for _, kind := range []string{"content", "hierarchy", "tracks", "any"} {
		if matched(kind, resync) {
			t.Errorf("%s matched the resync pair", kind)
		}
	}
	more := append(resync, eventRow{Kind: "hierarchy"}, eventRow{Kind: "content", PlaylistIDs: []string{"17"}})
	for _, kind := range []string{"content", "hierarchy", "any"} {
		if !matched(kind, more) {
			t.Errorf("%s did not match", kind)
		}
	}
	if matched("tracks", more) {
		t.Error("tracks matched")
	}
}

func TestParseFlags(t *testing.T) {
	o, err := parseFlags([]string{"-grpc", "127.0.0.1:1", "-http", "127.0.0.1:2", "-events", "1s", "-search-repeat", "3", "-checks", "trust,play"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if !o.checks["play"] || o.checks["collection"] || !o.checks["events"] || !o.checks["search-load"] || o.deviceID == "" {
		t.Fatalf("options %+v", o)
	}
	for _, bad := range [][]string{
		{"-grpc", "127.0.0.1:1"},
		{"-grpc", "nohost", "-http", "127.0.0.1:2"},
		{"-grpc", "127.0.0.1:1", "-http", "127.0.0.1:2", "-wait-event", "content"},
		{"-grpc", "127.0.0.1:1", "-http", "127.0.0.1:2", "-checks", "nope"},
		{"-grpc", "127.0.0.1:1", "-http", "127.0.0.1:2", "extra"},
	} {
		if _, err := parseFlags(bad, io.Discard); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
