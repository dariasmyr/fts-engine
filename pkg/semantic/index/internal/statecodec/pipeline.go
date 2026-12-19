package statecodec

import "github.com/dariasmyr/fts-engine/v2/internal/binio/record"

func encodePipelineConfig(e *record.Output, c *Pipeline, maxString int) {
	if c == nil {
		e.WriteUint32(0)
		return
	}
	e.WriteUint32(1)
	e.WriteUint32(uint32(c.Dimensions))
	e.WriteUint32(uint32(c.ContextTokens))
	e.WriteUint32(uint32(c.TargetBytes))
	e.WriteUint32(uint32(c.MaxBytes))
	e.WriteUint32(uint32(c.OverlapBytes))
	e.WriteUint32(uint32(c.MaxFields))
	e.WriteUint32(c.EncodingBehaviorVersion)
	e.WriteUint64(c.MaxSourceBytes)
	e.WriteUint64(c.MaxEmbeddingBytes)
	e.WriteString(c.ID, maxString)
	e.WriteString(c.Revision, maxString)
	e.WriteString(c.DocumentPrefix, maxString)
	e.WriteString(c.QueryPrefix, maxString)
}

func decodePipelineConfig(d *record.Input) *Pipeline {
	present := d.ReadUint32()
	if present == 0 {
		return nil
	}
	if present != 1 {
		d.RejectCorrupt()
		return nil
	}
	c := &Pipeline{}
	c.Dimensions = int(d.ReadUint32())
	c.ContextTokens = int(d.ReadUint32())
	c.TargetBytes = int(d.ReadUint32())
	c.MaxBytes = int(d.ReadUint32())
	c.OverlapBytes = int(d.ReadUint32())
	c.MaxFields = int(d.ReadUint32())
	c.EncodingBehaviorVersion = d.ReadUint32()
	c.MaxSourceBytes = d.ReadUint64()
	c.MaxEmbeddingBytes = d.ReadUint64()
	c.ID = d.ReadString()
	c.Revision = d.ReadString()
	c.DocumentPrefix = d.ReadString()
	c.QueryPrefix = d.ReadString()
	return c
}
