package simpleredis

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
)

func redisBulk(value string) []byte {
	if value == "" {
		return []byte("$-1\r\n")
	}
	return []byte(fmt.Sprintf("$%d\r\n%s\r\n", len(value), value))
}

type mockRedis struct {
	mu       sync.Mutex
	store    map[string]string
	commands []string
}

func startMockRedis(t *testing.T, store map[string]string) (*mockRedis, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	m := &mockRedis{store: store}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go m.handle(conn)
		}
	}()
	return m, ln.Addr().String()
}

func (m *mockRedis) handle(conn net.Conn) {
	defer conn.Close()
	rd := bufio.NewReader(conn)
	for {
		line, _, err := rd.ReadLine()
		if err != nil {
			return
		}
		fields := strings.Fields(string(line))
		if len(fields) == 0 {
			_, _ = conn.Write([]byte("+OK\r\n"))
			continue
		}
		m.mu.Lock()
		m.commands = append(m.commands, fields[0])
		m.mu.Unlock()
		switch strings.ToUpper(fields[0]) {
		case "GET":
			key := ""
			if len(fields) > 1 {
				key = fields[1]
			}
			m.mu.Lock()
			val := m.store[key]
			m.mu.Unlock()
			_, _ = conn.Write(redisBulk(val))
		case "MGET":
			keys := fields[1:]
			var body strings.Builder
			fmt.Fprintf(&body, "*%d\r\n", len(keys))
			m.mu.Lock()
			for _, key := range keys {
				body.Write(redisBulk(m.store[key]))
			}
			m.mu.Unlock()
			_, _ = conn.Write([]byte(body.String()))
		default:
			_, _ = conn.Write([]byte("+OK\r\n"))
		}
	}
}

func (m *mockRedis) commandCount(name string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, c := range m.commands {
		if strings.EqualFold(c, name) {
			n++
		}
	}
	return n
}

func TestGetHitAndMiss(t *testing.T) {
	_, addr := startMockRedis(t, map[string]string{"hit": "t"})
	var redis SimpleRedis
	redis.Init(addr, "", "")

	got, err := redis.Get("hit")
	if err != nil {
		t.Fatalf("Get hit: %v", err)
	}
	if string(got) != "t" {
		t.Fatalf("Get hit = %q", got)
	}

	_, err = redis.Get("missing")
	if err == nil || err.Error() != RedisMiss {
		t.Fatalf("Get miss = %v", err)
	}
}

func TestMGetHitsMissesAndEmpty(t *testing.T) {
	mock, addr := startMockRedis(t, map[string]string{
		"a": "t",
		"c": "f",
	})
	var redis SimpleRedis
	redis.Init(addr, "", "")

	got, err := redis.MGet([]string{"a", "b", "c"})
	if err != nil {
		t.Fatalf("MGet: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("MGet len = %d", len(got))
	}
	if string(got[0]) != "t" || got[1] != nil || string(got[2]) != "f" {
		t.Fatalf("MGet values = %#v", got)
	}
	if mock.commandCount("MGET") != 1 {
		t.Fatalf("expected one MGET, got %d", mock.commandCount("MGET"))
	}
	if mock.commandCount("GET") != 0 {
		t.Fatalf("MGet must not issue GET")
	}

	empty, err := redis.MGet(nil)
	if err != nil || empty != nil {
		t.Fatalf("empty MGet = %v %v", empty, err)
	}
}

func TestMGetUnreachable(t *testing.T) {
	var redis SimpleRedis
	redis.Init("127.0.0.1:1", "", "")
	_, err := redis.MGet([]string{"a"})
	if err == nil || err.Error() != RedisUnreachable {
		t.Fatalf("MGet unreachable = %v", err)
	}
}
