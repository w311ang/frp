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
	"crypto/tls"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fatedier/frp/pkg/msg"
	"github.com/fatedier/frp/pkg/transport"
)

func newPipeWorkConn(t *testing.T) (*WorkConn, net.Conn) {
	t.Helper()
	server, client := net.Pipe()
	t.Cleanup(func() {
		_ = server.Close()
		_ = client.Close()
	})
	return NewWorkConn(msg.NewConn(server, msg.NewV1ReadWriter(server))), client
}

func TestIdleWatchDetectsPeerClose(t *testing.T) {
	wc, peer := newPipeWorkConn(t)
	var calls atomic.Int32
	broken := make(chan struct{})
	wc.StartIdleWatch(func(time.Duration) {
		if calls.Add(1) == 1 {
			close(broken)
		}
	})

	require.NoError(t, peer.Close())
	select {
	case <-broken:
	case <-time.After(2 * time.Second):
		t.Fatal("idle watcher did not detect the closed peer")
	}

	require.True(t, wc.IsDead())
	require.False(t, wc.StopIdleWatch())
	require.Equal(t, int32(1), calls.Load())
}

func TestIdleWatchStopKeepsHealthyConnUsable(t *testing.T) {
	wc, peer := newPipeWorkConn(t)
	var calls atomic.Int32
	wc.StartIdleWatch(func(time.Duration) { calls.Add(1) })

	time.Sleep(20 * time.Millisecond)
	require.True(t, wc.StopIdleWatch())
	require.False(t, wc.IsDead())

	// The connection must still work in both directions after the watcher
	// is gone, and no byte may have been swallowed by it.
	go func() {
		_, _ = peer.Write([]byte("hello"))
	}()
	buf := make([]byte, 5)
	_, err := io.ReadFull(wc.conn, buf)
	require.NoError(t, err)
	require.Equal(t, "hello", string(buf))

	go func() {
		_, _ = wc.conn.Write([]byte("world"))
	}()
	_, err = io.ReadFull(peer, buf)
	require.NoError(t, err)
	require.Equal(t, "world", string(buf))

	require.Equal(t, int32(0), calls.Load())
}

func TestIdleWatchUnexpectedDataMarksDead(t *testing.T) {
	wc, peer := newPipeWorkConn(t)
	broken := make(chan struct{})
	wc.StartIdleWatch(func(time.Duration) { close(broken) })

	// frpc never sends anything before StartWorkConn, so any byte means the
	// connection is out of sync and must not be handed out.
	go func() {
		_, _ = peer.Write([]byte{0x01})
	}()
	select {
	case <-broken:
	case <-time.After(2 * time.Second):
		t.Fatal("idle watcher did not react to unexpected data")
	}
	require.False(t, wc.StopIdleWatch())
}

func TestStopIdleWatchWithoutStart(t *testing.T) {
	wc, _ := newPipeWorkConn(t)
	require.True(t, wc.StopIdleWatch())
}

// frpc -> frps work connections use TLS by default. Waking the watcher with a
// read deadline must leave the TLS session usable.
func TestIdleWatchStopKeepsTLSConnUsable(t *testing.T) {
	serverCfg, err := transport.NewServerTLSConfig("", "", "")
	require.NoError(t, err)
	clientCfg, err := transport.NewClientTLSConfig("", "", "", "")
	require.NoError(t, err)

	rawServer, rawClient := net.Pipe()
	t.Cleanup(func() {
		_ = rawServer.Close()
		_ = rawClient.Close()
	})
	tlsServer := tls.Server(rawServer, serverCfg)
	tlsClient := tls.Client(rawClient, clientCfg)
	handshake := make(chan error, 1)
	go func() { handshake <- tlsClient.Handshake() }()
	require.NoError(t, tlsServer.Handshake())
	require.NoError(t, <-handshake)

	wc := NewWorkConn(msg.NewConn(tlsServer, msg.NewV1ReadWriter(tlsServer)))
	wc.StartIdleWatch(func(time.Duration) { t.Error("healthy TLS connection reported broken") })
	time.Sleep(20 * time.Millisecond)
	require.True(t, wc.StopIdleWatch())

	go func() {
		_, _ = tlsClient.Write([]byte("hello"))
	}()
	buf := make([]byte, 5)
	_, err = io.ReadFull(wc.conn, buf)
	require.NoError(t, err)
	require.Equal(t, "hello", string(buf))

	go func() {
		_, _ = wc.conn.Write([]byte("world"))
	}()
	_, err = io.ReadFull(tlsClient, buf)
	require.NoError(t, err)
	require.Equal(t, "world", string(buf))
}
