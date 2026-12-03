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

package client

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fatedier/frp/pkg/auth"
	v1 "github.com/fatedier/frp/pkg/config/v1"
	"github.com/fatedier/frp/pkg/msg"
	"github.com/fatedier/frp/pkg/util/xlog"
)

// workConnTestConnector hands out connections produced by dial.
type workConnTestConnector struct {
	dial  func(attempt int) (*msg.Conn, error)
	calls atomic.Int32
}

func (c *workConnTestConnector) Connect() (*msg.Conn, error) {
	return c.dial(int(c.calls.Add(1)))
}

func (*workConnTestConnector) Close() error { return nil }

func shortenWorkConnRetry(t *testing.T) {
	t.Helper()
	oldInit, oldMax := workConnRetryInitDelay, workConnRetryMaxDelay
	workConnRetryInitDelay, workConnRetryMaxDelay = 10*time.Millisecond, 40*time.Millisecond
	t.Cleanup(func() {
		workConnRetryInitDelay, workConnRetryMaxDelay = oldInit, oldMax
	})
}

// newWorkConnTestControl returns a control whose session ends when the
// returned function is called.
func newWorkConnTestControl(t *testing.T, connector MessageConnector) (*Control, func()) {
	t.Helper()
	authRuntime, err := auth.BuildClientAuth(&v1.AuthClientConfig{
		Method: v1.AuthMethodToken,
		Token:  "token",
	})
	require.NoError(t, err)

	ctlClient, ctlServer := net.Pipe()
	ctlConn := msg.NewConn(ctlClient, msg.NewV1ReadWriter(ctlClient))
	ctl := &Control{
		ctx: context.Background(),
		xl:  xlog.FromContextSafe(context.Background()),
		sessionCtx: &SessionContext{
			Common:    &v1.ClientCommonConfig{},
			RunID:     "work-conn-retry",
			Conn:      ctlConn,
			Auth:      authRuntime,
			Connector: connector,
		},
		doneCh: make(chan struct{}),
	}
	ctl.msgDispatcher = msg.NewDispatcher(ctlConn)
	go ctl.msgDispatcher.Run()

	endSession := func() {
		_ = ctlServer.Close()
		_ = ctlClient.Close()
		<-ctl.msgDispatcher.Done()
	}
	t.Cleanup(endSession)
	return ctl, endSession
}

func TestReqWorkConnRetriesUntilDelivered(t *testing.T) {
	shortenWorkConnRetry(t)

	delivered := make(chan msg.Message, 1)
	connector := &workConnTestConnector{}
	connector.dial = func(attempt int) (*msg.Conn, error) {
		if attempt < 3 {
			return nil, errors.New("dial failed")
		}
		client, server := net.Pipe()
		go func() {
			m, err := msg.NewV1ReadWriter(server).ReadMsg()
			if err == nil {
				delivered <- m
			}
			// Close instead of answering StartWorkConn: frps owns the
			// connection now, so this must not cause another attempt.
			_ = server.Close()
		}()
		return msg.NewConn(client, msg.NewV1ReadWriter(client)), nil
	}
	ctl, _ := newWorkConnTestControl(t, connector)

	done := make(chan struct{})
	go func() {
		ctl.handleReqWorkConn(&msg.ReqWorkConn{})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleReqWorkConn did not finish")
	}
	select {
	case m := <-delivered:
		nwc, ok := m.(*msg.NewWorkConn)
		require.True(t, ok)
		require.Equal(t, "work-conn-retry", nwc.RunID)
	default:
		t.Fatal("work connection was not delivered")
	}
	require.Equal(t, int32(3), connector.calls.Load())
}

func TestReqWorkConnRetryStopsWithSession(t *testing.T) {
	shortenWorkConnRetry(t)

	connector := &workConnTestConnector{
		dial: func(int) (*msg.Conn, error) { return nil, errors.New("dial failed") },
	}
	ctl, endSession := newWorkConnTestControl(t, connector)

	done := make(chan struct{})
	go func() {
		ctl.handleReqWorkConn(&msg.ReqWorkConn{})
		close(done)
	}()

	require.Eventually(t, func() bool { return connector.calls.Load() >= 2 }, 5*time.Second, 5*time.Millisecond)
	endSession()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("retries did not stop after the session ended")
	}
	calls := connector.calls.Load()
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, calls, connector.calls.Load())
}

// A connection dialed while the session ends must not be delivered: frpc
// reuses the run id, so frps would add it to the next session's pool.
func TestReqWorkConnNotDeliveredAfterSessionEnded(t *testing.T) {
	gotMsg := make(chan bool, 1)
	var endSession func()
	connector := &workConnTestConnector{}
	connector.dial = func(int) (*msg.Conn, error) {
		endSession() // the session ends while this dial is in progress
		client, server := net.Pipe()
		go func() {
			_, err := msg.NewV1ReadWriter(server).ReadMsg()
			gotMsg <- err == nil
			_ = server.Close()
		}()
		return msg.NewConn(client, msg.NewV1ReadWriter(client)), nil
	}
	var ctl *Control
	ctl, endSession = newWorkConnTestControl(t, connector)

	ctl.handleReqWorkConn(&msg.ReqWorkConn{})

	select {
	case got := <-gotMsg:
		require.False(t, got, "NewWorkConn was sent after the session ended")
	case <-time.After(5 * time.Second):
		t.Fatal("work connection was neither delivered nor closed")
	}
	require.Equal(t, int32(1), connector.calls.Load())
}
