package imap

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
)

func TestUIDCommandsAndPeek(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()
	client := &NetClient{conn: clientConn, reader: bufio.NewReader(clientConn), writer: bufio.NewWriter(clientConn)}
	commands := make(chan string, 4)
	go func() {
		reader := bufio.NewReader(serverConn)
		for i := 0; i < 4; i++ {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimSpace(line)
			commands <- line
			tag := strings.Fields(line)[0]
			switch i {
			case 0:
				fmt.Fprintf(serverConn, "* OK [UIDVALIDITY 17] valid\r\n%s OK selected\r\n", tag)
			case 1:
				fmt.Fprintf(serverConn, "* SEARCH 91\r\n%s OK search\r\n", tag)
			case 2:
				fmt.Fprintf(serverConn, "* 1 FETCH (UID 91 BODY[] {4}\r\nmail)\r\n%s OK fetch\r\n", tag)
			case 3:
				fmt.Fprintf(serverConn, "%s OK stored\r\n", tag)
			}
		}
	}()
	if err := client.Select("INBOX"); err != nil || client.UIDValidity() != "17" {
		t.Fatalf("select: %v validity=%s", err, client.UIDValidity())
	}
	uids, err := client.Search("UNSEEN")
	if err != nil || len(uids) != 1 || uids[0] != "91" {
		t.Fatalf("search: %v %v", uids, err)
	}
	body, err := client.FetchRFC822("91")
	if err != nil || string(body) != "mail" {
		t.Fatalf("fetch: %q %v", body, err)
	}
	if err := client.MarkSeen("91"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"SELECT \"INBOX\"", "UID SEARCH UNSEEN", "UID FETCH 91 (BODY.PEEK[])", "UID STORE 91 +FLAGS.SILENT (\\Seen)"} {
		if got := <-commands; !strings.HasSuffix(got, want) {
			t.Fatalf("command %q does not end in %q", got, want)
		}
	}
}
