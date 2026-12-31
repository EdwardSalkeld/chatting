package bbmb

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestAdapterPublishJSONEnsuresQueueAndPublishesEncodedPayload(t *testing.T) {
	requests := make(chan bbmbRequest, 4)
	server := newFakeServer(t, func(request bbmbRequest) []byte {
		requests <- request
		switch request.command {
		case commandEnsureQueue:
			return []byte{statusOK}
		case commandAddMessage:
			if request.strings[0] != "chatting.tasks.v1" {
				t.Fatalf("queue = %q", request.strings[0])
			}
			if request.strings[2] != checksum([]byte(request.strings[1])) {
				t.Fatalf("checksum = %q", request.strings[2])
			}
			return append([]byte{statusOK}, writeString("guid-1")...)
		default:
			t.Fatalf("unexpected command: %d", request.command)
			return nil
		}
	})
	defer server.close()

	adapter := newTestAdapter(t, server.address)
	guid, err := adapter.PublishJSON(context.Background(), "chatting.tasks.v1", map[string]any{
		"message_type": "chatting.task.v1",
		"task_id":      "task:email:1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if guid != "guid-1" {
		t.Fatalf("guid = %q", guid)
	}

	ensure := <-requests
	if ensure.command != commandEnsureQueue || ensure.strings[0] != "chatting.tasks.v1" {
		t.Fatalf("ensure request = %#v", ensure)
	}
	add := <-requests
	if add.command != commandAddMessage {
		t.Fatalf("add command = %d", add.command)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(add.strings[1]), &payload); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"message_type": "chatting.task.v1", "task_id": "task:email:1"}
	if !reflect.DeepEqual(payload, want) {
		t.Fatalf("payload = %#v", payload)
	}
}

func TestAdapterPickupJSONReturnsObjectPayload(t *testing.T) {
	server := newFakeServer(t, func(request bbmbRequest) []byte {
		if request.command != commandPickupWithReceipt {
			t.Fatalf("unexpected command: %d", request.command)
		}
		if request.strings[0] != "chatting.egress.v1" {
			t.Fatalf("queue = %q", request.strings[0])
		}
		if request.timeoutSeconds != 5 || request.waitSeconds != 2 {
			t.Fatalf("timeouts = %d/%d", request.timeoutSeconds, request.waitSeconds)
		}
		payload := []byte{statusOK}
		payload = append(payload, writeString("guid-egress-1")...)
		payload = append(payload, writeString(`{"message_type":"chatting.egress.v2","sequence":0}`)...)
		payload = append(payload, writeString(checksum([]byte(`{"message_type":"chatting.egress.v2","sequence":0}`)))...)
		return append(payload, writeString("receipt-1")...)
	})
	defer server.close()

	adapter := newTestAdapter(t, server.address)
	picked, err := adapter.PickupJSON(context.Background(), "chatting.egress.v1", 5, 2)
	if err != nil {
		t.Fatal(err)
	}
	if picked == nil {
		t.Fatal("picked = nil")
	}
	if picked.Receipt != "receipt-1" {
		t.Fatal("missing receipt")
	}
	if picked.GUID != "guid-egress-1" {
		t.Fatalf("guid = %q", picked.GUID)
	}
	if picked.Payload["message_type"] != "chatting.egress.v2" {
		t.Fatalf("payload = %#v", picked.Payload)
	}
	if picked.Payload["sequence"] != float64(0) {
		t.Fatalf("sequence = %#v", picked.Payload["sequence"])
	}
}

func TestAdapterRejectsInvalidPickupPayload(t *testing.T) {
	for _, tc := range []struct{ payload, operation string }{
		{`{not-json`, "pickup_payload_invalid_json"},
		{`["not","object"]`, "pickup_payload_invalid_type"},
	} {
		t.Run(tc.operation, func(t *testing.T) {
			server := newPickupPayloadServer(t, "guid-bad", tc.payload)
			defer server.close()
			_, err := newTestAdapter(t, server.address).PickupJSON(context.Background(), "chatting.egress.v1", 30, 0)
			var opErr *OperationError
			if !errors.As(err, &opErr) || opErr.Operation != tc.operation {
				t.Fatalf("error = %#v", err)
			}
		})
	}
}

func TestAdapterAckDeletesMessage(t *testing.T) {
	server := newFakeServer(t, func(request bbmbRequest) []byte {
		if request.command != commandAcknowledge {
			t.Fatalf("unexpected command: %d", request.command)
		}
		if got, want := request.strings, []string{"chatting.egress.v1", "guid-1", "receipt-1"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("acknowledgement args = %#v", got)
		}
		return []byte{statusOK}
	})
	defer server.close()

	adapter := newTestAdapter(t, server.address)
	if err := adapter.Ack(context.Background(), "chatting.egress.v1", "guid-1", "receipt-1"); err != nil {
		t.Fatal(err)
	}
}

func newTestAdapter(t *testing.T, address string) *Adapter {
	t.Helper()
	client, err := NewClient(address)
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := NewAdapterWithClient(client)
	if err != nil {
		t.Fatal(err)
	}
	return adapter
}

func newPickupPayloadServer(t *testing.T, guid string, content string) *fakeServer {
	t.Helper()
	return newFakeServer(t, func(request bbmbRequest) []byte {
		if request.command != commandPickupWithReceipt {
			t.Fatalf("unexpected command: %d", request.command)
		}
		payload := []byte{statusOK}
		payload = append(payload, writeString(guid)...)
		payload = append(payload, writeString(content)...)
		payload = append(payload, writeString(checksum([]byte(content)))...)
		return append(payload, writeString("receipt-1")...)
	})
}

type fakeServer struct {
	listener net.Listener
	address  string
	done     chan struct{}
}

func newFakeServer(t *testing.T, handler func(bbmbRequest) []byte) *fakeServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fakeServer{
		listener: listener,
		address:  listener.Addr().String(),
		done:     make(chan struct{}),
	}
	go func() {
		defer close(server.done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				command, payload, err := readFrame(conn)
				if err != nil {
					t.Errorf("read frame: %v", err)
					return
				}
				request, err := parseRequest(command, payload)
				if err != nil {
					t.Errorf("parse request: %v", err)
					return
				}
				if err := writeFrame(conn, command, handler(request)); err != nil {
					t.Errorf("write frame: %v", err)
				}
			}()
		}
	}()
	return server
}

func (server *fakeServer) close() {
	_ = server.listener.Close()
	<-server.done
}

type bbmbRequest struct {
	command        byte
	strings        []string
	timeoutSeconds int
	waitSeconds    int
	data           []byte
}

func parseRequest(command byte, payload []byte) (bbmbRequest, error) {
	request := bbmbRequest{command: command}
	offset := 0
	readNextString := func() error {
		value, nextOffset, err := readString(payload, offset)
		if err != nil {
			return err
		}
		request.strings = append(request.strings, value)
		offset = nextOffset
		return nil
	}
	switch command {
	case commandEnsureQueue:
		if err := readNextString(); err != nil {
			return request, err
		}
	case commandAddMessage:
		for range 3 {
			if err := readNextString(); err != nil {
				return request, err
			}
		}
	case commandPickupWithReceipt:
		if err := readNextString(); err != nil {
			return request, err
		}
		if offset+4 > len(payload) {
			return request, errors.New("missing timeout")
		}
		request.timeoutSeconds = int(binary.BigEndian.Uint32(payload[offset : offset+4]))
		offset += 4
		if offset+4 <= len(payload) {
			request.waitSeconds = int(binary.BigEndian.Uint32(payload[offset : offset+4]))
		}
	case commandAcknowledge:
		for range 3 {
			if err := readNextString(); err != nil {
				return request, err
			}
		}
	case commandPutFile, commandGetFile:
		if err := readNextString(); err != nil {
			return request, err
		}
		request.data = payload[offset:]
	default:
		return request, errors.New("unknown command")
	}
	return request, nil
}

func TestClientTimesOutWhenBrokerStalls(t *testing.T) {
	address := newStallingServer(t)
	client := newTimeoutTestClient(t, address, 100*time.Millisecond)

	started := time.Now()
	err := client.EnsureQueue(context.Background(), "chatting.tasks.v1")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("returned after %s", elapsed)
	}
}

func TestClientCancellationUnblocksStalledRequest(t *testing.T) {
	address := newStallingServer(t)
	client := newTimeoutTestClient(t, address, time.Minute)

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	started := time.Now()
	_, err := client.AddMessage(ctx, "chatting.tasks.v1", "{}")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("returned after %s", elapsed)
	}
}

func TestClientPickupTimeoutCoversBrokerWait(t *testing.T) {
	server := newFakeServer(t, func(request bbmbRequest) []byte {
		time.Sleep(300 * time.Millisecond)
		return []byte{statusEmptyQueue}
	})
	defer server.close()
	client := newTimeoutTestClient(t, server.address, 100*time.Millisecond)
	adapter, err := NewAdapterWithClient(client)
	if err != nil {
		t.Fatal(err)
	}

	picked, err := adapter.PickupJSON(context.Background(), "chatting.tasks.v1", 30, 1)
	if err != nil {
		t.Fatal(err)
	}
	if picked != nil {
		t.Fatalf("picked = %#v", picked)
	}
}

func newTimeoutTestClient(t *testing.T, address string, timeout time.Duration) *Client {
	t.Helper()
	client, err := NewClient(address)
	if err != nil {
		t.Fatal(err)
	}
	client.SetIOTimeout(timeout)
	return client
}

// newStallingServer accepts connections and reads requests but never replies.
func newStallingServer(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	t.Cleanup(func() {
		_ = listener.Close()
		wg.Wait()
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer conn.Close()
				_, _ = io.Copy(io.Discard, conn)
			}()
		}
	}()
	return listener.Addr().String()
}

func TestAckRejectsStaleReceipt(t *testing.T) {
	server := newFakeServer(t, func(request bbmbRequest) []byte {
		if request.command != 0x06 {
			t.Errorf("unexpected acknowledgement command %d", request.command)
		}
		return []byte{statusNotFound}
	})
	defer server.close()
	adapter := newTestAdapter(t, server.address)
	if err := adapter.Ack(context.Background(), "jobs", "guid", "expired"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stale ack: %v", err)
	}
}

func TestAdapterStoresAndFetchesFiles(t *testing.T) {
	data := []byte("binary\x00\xff")
	getResponse := append([]byte{statusOK}, append(writeString(checksum(data)), data...)...)
	server := newFakeServer(t, func(request bbmbRequest) []byte {
		if request.command == commandPutFile {
			if request.strings[0] != checksum(data) || !bytes.Equal(request.data, data) {
				t.Errorf("put = %#v", request)
			}
			return append([]byte{statusOK}, writeString("FILE")...)
		}
		switch request.strings[0] {
		case "FILE":
			return getResponse
		case "DAMAGED":
			return append(getResponse, 'x')
		case "EXPIRED":
			return []byte{statusNotFound}
		default:
			return []byte{statusInternalError}
		}
	})
	defer server.close()
	adapter := newTestAdapter(t, server.address)
	ctx := context.Background()

	uri, err := adapter.PutFile(ctx, data)
	if err != nil || uri != "bbmb://FILE" {
		t.Fatalf("PutFile = %q, %v", uri, err)
	}
	if got, err := adapter.GetFile(ctx, uri); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("GetFile = %q, %v", got, err)
	}
	for uri, want := range map[string]error{
		"bbmb://EXPIRED": ErrFileUnavailable,
		"bbmb://DAMAGED": ErrFileUnavailable,
		"bbmb://OTHER":   ErrServer,
	} {
		if _, err := adapter.GetFile(ctx, uri); !errors.Is(err, want) {
			t.Errorf("GetFile(%s) = %v, want %v", uri, err, want)
		}
	}
	if _, err := adapter.GetFile(ctx, "file:///etc/passwd"); err == nil {
		t.Error("accepted a local path")
	}
	if _, err := adapter.PutFile(ctx, make([]byte, MaxFileSize+1)); !errors.Is(err, ErrMessageTooLarge) {
		t.Errorf("oversized PutFile = %v", err)
	}
}
