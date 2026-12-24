package aconn

import (
	"crypto/tls"
	"io"
	"net"

	kcp "github.com/xtaci/kcp-go/v5"
)

// batchWriter belongs to one writer goroutine. All frames are already encoded.
type batchWriter struct {
	buffers net.Buffers
	scratch []byte
}

func writeBytes(w io.Writer, p []byte) error {
	n, err := w.Write(p)
	if err == nil && n != len(p) {
		return io.ErrShortWrite
	}
	return err
}

func (*batchWriter) writeFrame(raw net.Conn, frame outboundFrame) error {
	return writeBytes(raw, frame.data)
}

func (w *batchWriter) writeBatch(raw net.Conn, batch []outboundFrame) error {
	if _, ok := raw.(*tls.Conn); ok {
		return w.writeTLS(raw, batch)
	}
	if cap(w.buffers) < len(batch) {
		w.buffers = make(net.Buffers, len(batch))
	}
	bufs := w.buffers[:len(batch)]
	var size int64
	for i, f := range batch {
		bufs[i] = f.data
		size += int64(len(f.data))
	}
	// WriteTo advances its receiver even on failure. Restore the original span.
	w.buffers = bufs
	var n int64
	var err error
	if session, ok := raw.(*kcp.UDPSession); ok {
		written, e := session.WriteBuffers(bufs)
		n, err = int64(written), e
	} else {
		n, err = w.buffers.WriteTo(raw)
	}
	clear(bufs)
	w.buffers = bufs[:0]
	if err == nil && n != size {
		return io.ErrShortWrite
	}
	return err
}

// Combine adjacent small frames up to one TLS plaintext record. Large
// frames go directly to crypto/tls without copying into scratch.
func (w *batchWriter) writeTLS(dst io.Writer, batch []outboundFrame) error {
	const limit = 16 << 10
	for len(batch) > 0 {
		n, size := 1, len(batch[0].data)
		for n < len(batch) && len(batch[n].data) <= limit-size {
			size += len(batch[n].data)
			n++
		}
		data := batch[0].data
		if n > 1 {
			if cap(w.scratch) < size {
				w.scratch = make([]byte, size)
			}
			data = w.scratch[:0]
			for _, frame := range batch[:n] {
				data = append(data, frame.data...)
			}
		}
		if err := writeBytes(dst, data); err != nil {
			return err
		}
		batch = batch[n:]
	}
	return nil
}
