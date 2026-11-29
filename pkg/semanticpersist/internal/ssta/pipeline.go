package ssta

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/recordcodec"
)

func encodePipelineConfig(e *recordcodec.Encoder, c *service.PipelineConfig, maxString int) {
	if c == nil {
		e.WriteUint32(0)
		return
	}
	e.WriteUint32(1)
	e.WriteUint32(uint32(c.Model.Dimensions))
	e.WriteUint32(uint32(c.Model.ContextTokens))
	e.WriteUint32(uint32(c.Chunking.TargetBytes))
	e.WriteUint32(uint32(c.Chunking.MaxBytes))
	e.WriteUint32(uint32(c.Chunking.OverlapBytes))
	e.WriteUint32(uint32(c.Limits.MaxFields))
	e.WriteUint32(c.EncodingBehaviorVersion)
	e.WriteUint64(c.Limits.MaxSourceBytes)
	e.WriteUint64(c.Limits.MaxEmbeddingBytes)
	e.WriteString(c.Model.ID, maxString)
	e.WriteString(c.Model.Revision, maxString)
	e.WriteString(c.Model.DocumentPrefix, maxString)
	e.WriteString(c.Model.QueryPrefix, maxString)
}

func decodePipelineConfig(d *recordcodec.Decoder) *service.PipelineConfig {
	present := d.ReadUint32()
	if present == 0 {
		return nil
	}
	if present != 1 {
		d.RejectCorrupt()
		return nil
	}
	c := &service.PipelineConfig{}
	c.Model.Dimensions = int(d.ReadUint32())
	c.Model.ContextTokens = int(d.ReadUint32())
	c.Chunking.TargetBytes = int(d.ReadUint32())
	c.Chunking.MaxBytes = int(d.ReadUint32())
	c.Chunking.OverlapBytes = int(d.ReadUint32())
	c.Limits.MaxFields = int(d.ReadUint32())
	c.EncodingBehaviorVersion = d.ReadUint32()
	c.Limits.MaxSourceBytes = d.ReadUint64()
	c.Limits.MaxEmbeddingBytes = d.ReadUint64()
	c.Model.ID = d.ReadString()
	c.Model.Revision = d.ReadString()
	c.Model.DocumentPrefix = d.ReadString()
	c.Model.QueryPrefix = d.ReadString()
	return c
}
