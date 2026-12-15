// Package stream provides low-level Server-Sent Events (SSE) reading, writing,
// buffer pooling, and stream timing metrics.
package stream

import (
	"bufio"
	"io"
	"sync"
)

const defaultBufSize = 4096

var bufioReaderPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, defaultBufSize)
	},
}

var byteSlicePool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, defaultBufSize)
		return &b
	},
}

func getBufioReader(r io.Reader) *bufio.Reader {
	br, _ := bufioReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	return br
}

func putBufioReader(br *bufio.Reader) {
	if br == nil {
		return
	}
	br.Reset(nil)
	bufioReaderPool.Put(br)
}

func getByteSlice() *[]byte {
	bp, _ := byteSlicePool.Get().(*[]byte)
	*bp = (*bp)[:0]
	return bp
}

func putByteSlice(bp *[]byte) {
	if bp == nil {
		return
	}
	// Do not retain oversized buffers in the pool.
	if cap(*bp) > 64*1024 {
		return
	}
	*bp = (*bp)[:0]
	byteSlicePool.Put(bp)
}
