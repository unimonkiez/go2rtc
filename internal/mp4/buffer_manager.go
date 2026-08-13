package mp4

import (
	"net/url"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
)

// BufferManager manages per-stream MP4 buffers
type BufferManager struct {
	mu      sync.RWMutex
	buffers map[string]*bufferEntry
	maxAge  time.Duration // how long to keep fragments in buffer
}

type bufferEntry struct {
	buffer   *StreamBuffer
	consumer *BufferConsumer
}

// Global buffer manager instance
var bufferManager = &BufferManager{
	buffers: make(map[string]*bufferEntry),
	maxAge:  60 * time.Second, // default: keep 60 seconds of footage
}

// GetBuffer returns the buffer for a stream, creating it if necessary
func (m *BufferManager) GetBuffer(streamName string) *StreamBuffer {
	m.mu.RLock()
	entry, ok := m.buffers[streamName]
	m.mu.RUnlock()

	if ok && entry.buffer != nil {
		return entry.buffer
	}

	// Create new buffer
	m.mu.Lock()
	defer m.mu.Unlock()

	// Double-check after acquiring write lock
	entry, ok = m.buffers[streamName]
	if ok && entry.buffer != nil {
		return entry.buffer
	}

	buffer := NewStreamBuffer(m.maxAge)
	m.buffers[streamName] = &bufferEntry{buffer: buffer}

	// Start the buffer consumer in a goroutine
	go m.startBufferConsumer(streamName, buffer)

	return buffer
}

// startBufferConsumer starts a consumer that continuously writes to the buffer
func (m *BufferManager) startBufferConsumer(streamName string, buffer *StreamBuffer) {
	stream := streams.Get(streamName)
	if stream == nil {
		// try to create/patch the stream (like handlerMP4 does with GetOrPatch)
		query := url.Values{}
		query.Set("src", streamName)
		var err error
		stream, err = streams.GetOrPatch(query)
		if err != nil || stream == nil {
			log.Error().Str("stream", streamName).Err(err).Msg("[buffer] stream not found")
			m.mu.Lock()
			delete(m.buffers, streamName)
			m.mu.Unlock()
			return
		}
	}

	// Use comprehensive medias (like mp4=all) to support all audio codecs
	medias := []*core.Media{
		{
			Kind:      core.KindVideo,
			Direction: core.DirectionSendonly,
			Codecs: []*core.Codec{
				{Name: core.CodecH264},
				{Name: core.CodecH265},
			},
		},
		{
			Kind:      core.KindAudio,
			Direction: core.DirectionSendonly,
			Codecs: []*core.Codec{
				{Name: core.CodecAAC},
				{Name: core.CodecPCMA},
				{Name: core.CodecPCMU},
				{Name: core.CodecPCM},
				{Name: core.CodecPCML},
				{Name: core.CodecOpus},
				{Name: core.CodecMP3},
			},
		},
	}

	consumer := NewBufferConsumer(buffer, medias)

	if err := stream.AddConsumer(consumer); err != nil {
		log.Error().Err(err).Str("stream", streamName).Msg("[buffer] failed to add consumer")
		m.mu.Lock()
		delete(m.buffers, streamName)
		m.mu.Unlock()
		return
	}

	m.mu.Lock()
	if entry, ok := m.buffers[streamName]; ok {
		entry.consumer = consumer
	}
	m.mu.Unlock()

	log.Info().Str("stream", streamName).Msg("[buffer] started buffering")
}
