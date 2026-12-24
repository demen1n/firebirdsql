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
	"fmt"
	"strconv"
	"strings"
)

// maxFetchSize is the largest row count op_fetch can carry: the server
// reads it as an unsigned 16-bit number.
const maxFetchSize = 65535

// parseFetchSize parses the fetch_size option: the rows one op_fetch asks
// for. An empty value is the default, fetchRowBatchSize.
func parseFetchSize(s string) (int32, error) {
	t := strings.TrimSpace(s)
	if t == "" {
		return fetchRowBatchSize, nil
	}
	n, err := strconv.Atoi(t)
	if err != nil || n < 1 || n > maxFetchSize {
		return 0, fmt.Errorf("firebirdsql: invalid fetch_size value %q (want 1 to %d)", s, maxFetchSize)
	}
	return int32(n), nil
}

// fetchRows is the row count op_fetch asks for.
func (p *wireProtocol) fetchRows() int32 {
	if p.fetchSize > 0 {
		return p.fetchSize
	}
	return fetchRowBatchSize
}
