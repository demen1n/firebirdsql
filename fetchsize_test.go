/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2013-2020 Hajime Nakagami

Permission is hereby granted, free of charge, to any person obtaining a copy of
this software and associated documentation files (the "Software"), to deal in
the Software without restriction, including without limitation the rights to
use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
the Software, and to permit persons to whom the Software is furnished to do so,
subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
*******************************************************************************/

package firebirdsql

import (
	"database/sql"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func TestParseFetchSize(t *testing.T) {
	for _, tt := range []struct {
		in   string
		want int32
		bad  bool
	}{
		{in: "", want: fetchRowBatchSize},
		{in: "1", want: 1},
		{in: " 5000 ", want: 5000},
		{in: "65535", want: 65535},
		{in: "65536", bad: true},
		{in: "0", bad: true},
		{in: "-1", bad: true},
		{in: "many", bad: true},
	} {
		got, err := parseFetchSize(tt.in)
		if (err != nil) != tt.bad || got != tt.want {
			t.Errorf("parseFetchSize(%q) = %d, %v; want %d, error %v", tt.in, got, err, tt.want, tt.bad)
		}
	}
	if _, err := parseDSN("u:p@localhost/db?fetch_size=0"); err == nil {
		t.Error("parseDSN accepts fetch_size=0")
	}
}

func TestOpFetchAsksForFetchSize(t *testing.T) {
	for _, tt := range []struct{ size, want int32 }{{0, fetchRowBatchSize}, {5000, 5000}} {
		client, server := net.Pipe()
		wc, err := newWireChannel(client)
		if err != nil {
			t.Fatal(err)
		}
		wp := &wireProtocol{conn: wc, fetchSize: tt.size}
		sent := make(chan error, 1)
		go func() { sent <- wp.opFetch(1, []byte{1, 2, 3, 4}) }()

		// op_fetch, the statement, the BLR with its length, the message, the count
		packet := make([]byte, 6*4)
		_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
		if _, err := io.ReadFull(server, packet); err != nil {
			t.Fatal(err)
		}
		if err := <-sent; err != nil {
			t.Fatal(err)
		}
		if got := int32(binary.BigEndian.Uint32(packet[20:])); got != tt.want {
			t.Errorf("fetchSize %d: asked for %d rows, want %d", tt.size, got, tt.want)
		}
		_ = client.Close()
		_ = server.Close()
	}
}

// Every row arrives once and in order, whatever the size, and the connection
// serves the next query after a result closed halfway.
func TestFetchSizeLive(t *testing.T) {
	const rowsWanted = 12000
	query := `execute block returns (n integer, s varchar(50)) as
begin
  n = 0;
  while (n < 12000) do begin n = n + 1; s = 'row ' || n; suspend; end
end`
	dsn := GetTestDSN("test_fetch_size_")
	created, err := sql.Open("firebirdsql_createdb", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer created.Close()
	if err := created.Ping(); err != nil {
		t.Fatal(err)
	}
	for _, size := range []string{"1000", "5000", "65535"} {
		t.Run(size, func(t *testing.T) {
			db, err := sql.Open("firebirdsql", dsn+"?fetch_size="+size)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, stop := range []int{10, rowsWanted} {
				rows, err := db.Query(query)
				if err != nil {
					t.Fatal(err)
				}
				read := 0
				for read < stop && rows.Next() {
					var n int
					var s string
					if err := rows.Scan(&n, &s); err != nil {
						t.Fatal(err)
					}
					if read++; n != read {
						t.Fatalf("row %d has n = %d", read, n)
					}
				}
				if stop == rowsWanted && rows.Next() {
					t.Error("more rows than there are")
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				if read != stop {
					t.Fatalf("read %d rows, want %d", read, stop)
				}
			}
		})
	}
}
