// Copyright 2026 The frp Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package proxy

import (
	"errors"
	"net"
	"os"
	"time"
)

// StartIdleWatch starts watching an idle pooled work connection.
//
// While a work connection waits in the pool, frpc sends nothing on it until
// it receives StartWorkConn. So a blocking read that returns for any reason
// (EOF, reset, keepalive timeout, or unexpected data) means the connection
// can no longer be used. In that case the connection is closed, marked dead
// and onDead is called exactly once, so the owner can request a replacement
// right away instead of discovering the broken connection when a user
// connection needs it.
//
// The watcher works on the outermost connection, so it is independent of the
// transport wrapping (plain TCP, TLS, tcp mux stream, QUIC stream, ...).
//
// onDead gets how long the connection had been watched, so the owner can tell
// connections that break right after joining the pool. It runs before
// StopIdleWatch returns and must not block.
func (c *WorkConn) StartIdleWatch(onDead func(watched time.Duration)) {
	start := time.Now()
	c.watchMu.Lock()
	if c.watching || c.dead {
		c.watchMu.Unlock()
		return
	}
	c.watching = true
	c.stopping = false
	done := make(chan struct{})
	c.watchDone = done
	c.watchMu.Unlock()

	go func() {
		defer close(done)
		buf := make([]byte, 1)
		n, err := c.conn.Conn.Read(buf)

		c.watchMu.Lock()
		if c.stopping && n == 0 && isTimeout(err) {
			// Interrupted on purpose by StopIdleWatch.
			c.watchMu.Unlock()
			return
		}
		c.dead = true
		c.watchMu.Unlock()

		_ = c.conn.Close()
		// If StopIdleWatch is already waiting, it reports the connection as
		// dead and the caller discards it; a replacement is still needed.
		if onDead != nil {
			onDead(time.Since(start))
		}
	}()
}

func isTimeout(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// StopIdleWatch stops the idle watcher before the connection is handed out.
// It returns false if the connection was found dead and must not be used.
func (c *WorkConn) StopIdleWatch() bool {
	c.watchMu.Lock()
	if !c.watching {
		dead := c.dead
		c.watchMu.Unlock()
		return !dead
	}
	if c.dead {
		c.watching = false
		c.watchMu.Unlock()
		return false
	}
	c.stopping = true
	done := c.watchDone
	c.watchMu.Unlock()

	// Wake up the blocked read and wait until the watcher is gone, so it can
	// never race with the real user of the connection.
	_ = c.conn.SetReadDeadline(time.Now())
	<-done
	_ = c.conn.SetReadDeadline(time.Time{})

	c.watchMu.Lock()
	c.watching = false
	dead := c.dead
	c.watchMu.Unlock()
	return !dead
}

// IsDead reports whether the idle watcher has found the connection broken.
func (c *WorkConn) IsDead() bool {
	c.watchMu.Lock()
	defer c.watchMu.Unlock()
	return c.dead
}
