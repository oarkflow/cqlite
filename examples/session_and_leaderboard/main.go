// Command session_and_leaderboard is a game backend's fast path on the embedded
// key-value store: sessions that expire, a live leaderboard, a per-player
// request limit, and a lock so that one process closes the season.
//
// Expect: the session's remaining time, the top three players, five of eight
// requests allowed and the second lock attempt refused.
//
// Run: go run ./examples/session_and_leaderboard
package main

import (
	"fmt"
	"log"
	"os"
	"time"

	"github.com/oarkflow/cqlite/kv"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	dir, err := os.MkdirTemp("", "leaderboard")
	check(err)
	defer os.RemoveAll(dir)
	db, err := kv.Open(dir, kv.Options{})
	check(err)
	defer db.Close()

	_, err = db.SetWith("session:ann", []byte("player=ann"), kv.SetOptions{TTL: 30 * time.Minute})
	check(err)
	ttl, err := db.TTL("session:ann")
	check(err)
	fmt.Println("ann's session expires in", ttl.Round(time.Minute))

	for _, m := range []kv.Member{{Name: "ann", Score: 120}, {Name: "bo", Score: 90}, {Name: "cy", Score: 150}} {
		_, err = db.ZAdd("board", m)
		check(err)
	}
	_, err = db.ZIncrBy("board", "bo", 75)
	check(err)
	top, err := db.ZRange("board", 0, 2, true)
	check(err)
	for i, m := range top {
		fmt.Printf("%d. %-3s %3.0f\n", i+1, m.Name, m.Score)
	}

	allowed := 0
	for range 8 { // at most 5 requests a minute
		n, err := db.IncrBy("rate:ann", 1)
		check(err)
		if n == 1 {
			_, err = db.Expire("rate:ann", time.Minute)
			check(err)
		}
		if n <= 5 {
			allowed++
		}
	}
	fmt.Println("requests allowed:", allowed, "of 8")

	token, err := db.Lock("season:close", 10*time.Second)
	check(err)
	_, err = db.Lock("season:close", 10*time.Second)
	fmt.Println("second closer:", err)
	check(db.Unlock("season:close", token))
}
