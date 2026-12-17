package fts

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

const indexSnapshotVersion uint16 = 5
const multiIndexSnapshotVersion uint16 = 6
const filterSnapshotVersion uint16 = 2

const (
	snapshotKindSingle = "single"
	snapshotKindMulti  = "multi"
)

type IndexSnapshotSaver func(index Index, w io.Writer) error
type IndexSnapshotLoader func(r io.Reader) (Index, error)

type FilterSnapshotSaver func(filter Filter, w io.Writer) error
type FilterSnapshotLoader func(r io.Reader) (Filter, error)

type Serializable interface {
	Serialize(w io.Writer) error
}

type LoadedIndexSnapshot struct {
	IndexName       string
	Index           Index
	CollectionStats *CollectionStatsSnapshot
	Registry        []document.ID
	Tombstones      []uint64
	Pipelines       map[string]PipelineDescriptor
	KeyGenerator    *KeyGeneratorDescriptor
}

type LoadedMultiIndexSnapshot struct {
	Fields          map[string]LoadedIndexSnapshot
	CollectionStats *CollectionStatsSnapshot
	Registry        []document.ID
	Tombstones      []uint64
	Pipelines       map[string]PipelineDescriptor
	KeyGenerator    *KeyGeneratorDescriptor
}

type LoadedFilterSnapshot struct {
	FilterName string
	Filter     Filter
}

type indexEnvelope struct {
	Version         uint16
	Kind            string
	IndexName       string
	IndexPayload    []byte
	CollectionStats *CollectionStatsSnapshot
	Registry        []document.ID
	Tombstones      []uint64
	Pipelines       map[string]PipelineDescriptor
	KeyGenerator    *KeyGeneratorDescriptor
}

type multiIndexField struct {
	FieldName string
	IndexName string
	Payload   []byte
}

type multiIndexEnvelope struct {
	Version         uint16
	Kind            string
	Fields          []multiIndexField
	CollectionStats *CollectionStatsSnapshot
	Registry        []document.ID
	Tombstones      []uint64
	Pipelines       map[string]PipelineDescriptor
	KeyGenerator    *KeyGeneratorDescriptor
}

type filterEnvelope struct {
	Version       uint16
	FilterName    string
	FilterPayload []byte
}

// SnapshotRegistry owns index and filter snapshot codecs for one persistence context.
type SnapshotRegistry struct {
	mu                   sync.RWMutex
	indexSnapshotCodecs  map[string]indexSnapshotCodec
	filterSnapshotCodecs map[string]filterSnapshotCodec
}

// NewSnapshotRegistry creates an empty snapshot codec registry.
func NewSnapshotRegistry() *SnapshotRegistry {
	return &SnapshotRegistry{
		indexSnapshotCodecs:  make(map[string]indexSnapshotCodec),
		filterSnapshotCodecs: make(map[string]filterSnapshotCodec),
	}
}

type indexSnapshotCodec struct {
	save IndexSnapshotSaver
	load IndexSnapshotLoader
}

type filterSnapshotCodec struct {
	save FilterSnapshotSaver
	load FilterSnapshotLoader
}

func (r *SnapshotRegistry) RegisterIndexSnapshotCodec(name string, saver IndexSnapshotSaver, loader IndexSnapshotLoader) error {
	if r == nil {
		return fmt.Errorf("fts: register index snapshot codec: nil registry")
	}
	if name == "" {
		return fmt.Errorf("fts: register index snapshot codec: empty name")
	}
	if saver == nil {
		return fmt.Errorf("fts: register index snapshot codec: nil saver")
	}
	if loader == nil {
		return fmt.Errorf("fts: register index snapshot codec: nil loader")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.indexSnapshotCodecs == nil {
		r.indexSnapshotCodecs = make(map[string]indexSnapshotCodec)
	}

	if _, exists := r.indexSnapshotCodecs[name]; exists {
		return fmt.Errorf("fts: register index snapshot codec: duplicate name %q", name)
	}

	r.indexSnapshotCodecs[name] = indexSnapshotCodec{save: saver, load: loader}
	return nil
}

func (r *SnapshotRegistry) RegisterFilterSnapshotCodec(name string, saver FilterSnapshotSaver, loader FilterSnapshotLoader) error {
	if r == nil {
		return fmt.Errorf("fts: register filter snapshot codec: nil registry")
	}
	if name == "" {
		return fmt.Errorf("fts: register filter snapshot codec: empty name")
	}
	if saver == nil {
		return fmt.Errorf("fts: register filter snapshot codec: nil saver")
	}
	if loader == nil {
		return fmt.Errorf("fts: register filter snapshot codec: nil loader")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.filterSnapshotCodecs == nil {
		r.filterSnapshotCodecs = make(map[string]filterSnapshotCodec)
	}

	if _, exists := r.filterSnapshotCodecs[name]; exists {
		return fmt.Errorf("fts: register filter snapshot codec: duplicate name %q", name)
	}

	r.filterSnapshotCodecs[name] = filterSnapshotCodec{save: saver, load: loader}
	return nil
}

func (r *SnapshotRegistry) SaveIndexSnapshotWithState(w io.Writer, indexName string, index Index, stats *CollectionStatsSnapshot, registry []document.ID, tombstones []uint64, pipelines map[string]PipelineDescriptor, keyGenerator *KeyGeneratorDescriptor) error {
	if w == nil {
		return fmt.Errorf("fts: save index snapshot: nil writer")
	}
	if index == nil {
		return fmt.Errorf("fts: save index snapshot: nil index")
	}
	if indexName == "" {
		return fmt.Errorf("fts: save index snapshot: empty index name")
	}
	if err := ValidatePipelineFields([]string{document.DefaultField}, pipelines); err != nil {
		return fmt.Errorf("fts: save index snapshot: %w", err)
	}
	if keyGenerator == nil {
		return fmt.Errorf("fts: save index snapshot: key generator descriptor is unavailable")
	}

	indexCodec, ok := r.indexCodecByName(indexName)
	if !ok {
		return fmt.Errorf("fts: save index snapshot: unknown index codec %q", indexName)
	}

	var indexPayload bytes.Buffer
	if err := indexCodec.save(index, &indexPayload); err != nil {
		return fmt.Errorf("fts: save index snapshot: encode index %q: %w", indexName, err)
	}

	envelope := indexEnvelope{
		Version:         indexSnapshotVersion,
		Kind:            snapshotKindSingle,
		IndexName:       indexName,
		IndexPayload:    indexPayload.Bytes(),
		CollectionStats: stats,
		Registry:        append([]document.ID(nil), registry...),
		Tombstones:      append([]uint64(nil), tombstones...),
		Pipelines:       clonePipelineDescriptors(pipelines),
		KeyGenerator:    cloneKeyGeneratorDescriptor(keyGenerator),
	}

	if err := gob.NewEncoder(w).Encode(envelope); err != nil {
		return fmt.Errorf("fts: save index snapshot: encode envelope: %w", err)
	}

	return nil
}

func (registry *SnapshotRegistry) LoadIndexSnapshot(reader io.Reader) (*LoadedIndexSnapshot, error) {
	if registry == nil {
		return nil, fmt.Errorf("fts: load index snapshot: nil registry")
	}
	if reader == nil {
		return nil, fmt.Errorf("fts: load index snapshot: nil reader")
	}

	var envelope indexEnvelope
	if err := gob.NewDecoder(reader).Decode(&envelope); err != nil {
		return nil, fmt.Errorf("fts: load index snapshot: decode envelope: %w", err)
	}

	if envelope.Version != indexSnapshotVersion {
		if envelope.Version > 0 && envelope.Version < indexSnapshotVersion {
			if envelope.Version == indexSnapshotVersion-1 {
				return nil, fmt.Errorf("fts: load index snapshot: legacy version %d uses analyzer metadata: %w", envelope.Version, ErrPersistenceRebuildRequired)
			}
			return nil, fmt.Errorf("fts: load index snapshot: legacy version %d: %w", envelope.Version, ErrPersistenceRebuildRequired)
		}
		return nil, fmt.Errorf("fts: load index snapshot: unsupported version %d", envelope.Version)
	}
	if envelope.Kind != snapshotKindSingle {
		return nil, fmt.Errorf("fts: load index snapshot: invalid snapshot kind %q", envelope.Kind)
	}
	if envelope.IndexName == "" {
		return nil, fmt.Errorf("fts: load index snapshot: empty index name")
	}
	if err := ValidatePipelineFields([]string{document.DefaultField}, envelope.Pipelines); err != nil {
		return nil, fmt.Errorf("fts: load index snapshot: %w", err)
	}

	indexCodec, ok := registry.indexCodecByName(envelope.IndexName)
	if !ok {
		return nil, fmt.Errorf("fts: load index snapshot: unknown index codec %q", envelope.IndexName)
	}

	index, err := indexCodec.load(bytes.NewReader(envelope.IndexPayload))
	if err != nil {
		return nil, fmt.Errorf("fts: load index snapshot: decode index %q: %w", envelope.IndexName, err)
	}

	return &LoadedIndexSnapshot{
		IndexName:       envelope.IndexName,
		Index:           index,
		CollectionStats: envelope.CollectionStats,
		Registry:        append([]document.ID(nil), envelope.Registry...),
		Tombstones:      append([]uint64(nil), envelope.Tombstones...),
		Pipelines:       clonePipelineDescriptors(envelope.Pipelines),
		KeyGenerator:    cloneKeyGeneratorDescriptor(envelope.KeyGenerator),
	}, nil
}

func (r *SnapshotRegistry) SaveMultiIndexSnapshotWithState(w io.Writer, fieldCodecs map[string]string, indexes map[string]Index, stats *CollectionStatsSnapshot, registry []document.ID, tombstones []uint64, pipelines map[string]PipelineDescriptor, keyGenerator *KeyGeneratorDescriptor) error {
	if w == nil {
		return fmt.Errorf("fts: save multi-index snapshot: nil writer")
	}
	if keyGenerator == nil {
		return fmt.Errorf("fts: save multi-index snapshot: key generator descriptor is unavailable")
	}

	fieldNames := make([]string, 0, len(indexes))
	for fieldName := range indexes {
		fieldNames = append(fieldNames, fieldName)
	}
	slices.Sort(fieldNames)
	if err := ValidatePipelineFields(fieldNames, pipelines); err != nil {
		return fmt.Errorf("fts: save multi-index snapshot: %w", err)
	}

	fields := make([]multiIndexField, 0, len(indexes))
	for _, fieldName := range fieldNames {
		if fieldName == "" {
			return fmt.Errorf("fts: save multi-index snapshot: empty field name")
		}

		index := indexes[fieldName]
		if index == nil {
			return fmt.Errorf("fts: save multi-index snapshot: nil index for field %q", fieldName)
		}

		codecName, ok := fieldCodecs[fieldName]
		if !ok || codecName == "" {
			return fmt.Errorf("fts: save multi-index snapshot: no codec configured for field %q", fieldName)
		}

		indexCodec, ok := r.indexCodecByName(codecName)
		if !ok {
			return fmt.Errorf("fts: save multi-index snapshot: unknown index codec %q for field %q", codecName, fieldName)
		}

		var payload bytes.Buffer
		if err := indexCodec.save(index, &payload); err != nil {
			return fmt.Errorf("fts: save multi-index snapshot: encode field %q with codec %q: %w", fieldName, codecName, err)
		}

		fields = append(fields, multiIndexField{
			FieldName: fieldName,
			IndexName: codecName,
			Payload:   payload.Bytes(),
		})
	}

	envelope := multiIndexEnvelope{
		Version:         multiIndexSnapshotVersion,
		Kind:            snapshotKindMulti,
		Fields:          fields,
		CollectionStats: stats,
		Registry:        append([]document.ID(nil), registry...),
		Tombstones:      append([]uint64(nil), tombstones...),
		Pipelines:       clonePipelineDescriptors(pipelines),
		KeyGenerator:    cloneKeyGeneratorDescriptor(keyGenerator),
	}

	if err := gob.NewEncoder(w).Encode(envelope); err != nil {
		return fmt.Errorf("fts: save multi-index snapshot: encode envelope: %w", err)
	}

	return nil
}

func (registry *SnapshotRegistry) LoadMultiIndexSnapshot(reader io.Reader) (*LoadedMultiIndexSnapshot, error) {
	if registry == nil {
		return nil, fmt.Errorf("fts: load multi-index snapshot: nil registry")
	}
	if reader == nil {
		return nil, fmt.Errorf("fts: load multi-index snapshot: nil reader")
	}

	var envelope multiIndexEnvelope
	if err := gob.NewDecoder(reader).Decode(&envelope); err != nil {
		return nil, fmt.Errorf("fts: load multi-index snapshot: decode envelope: %w", err)
	}

	if envelope.Version != multiIndexSnapshotVersion {
		if envelope.Version > 0 && envelope.Version < multiIndexSnapshotVersion {
			if envelope.Version == multiIndexSnapshotVersion-1 {
				return nil, fmt.Errorf("fts: load multi-index snapshot: legacy version %d uses analyzer metadata: %w", envelope.Version, ErrPersistenceRebuildRequired)
			}
			return nil, fmt.Errorf("fts: load multi-index snapshot: legacy version %d: %w", envelope.Version, ErrPersistenceRebuildRequired)
		}
		return nil, fmt.Errorf("fts: load multi-index snapshot: unsupported version %d", envelope.Version)
	}
	if envelope.Kind != snapshotKindMulti {
		return nil, fmt.Errorf("fts: load multi-index snapshot: invalid snapshot kind %q", envelope.Kind)
	}
	fieldNames := make([]string, 0, len(envelope.Fields))
	for _, field := range envelope.Fields {
		fieldNames = append(fieldNames, field.FieldName)
	}
	if err := ValidatePipelineFields(fieldNames, envelope.Pipelines); err != nil {
		return nil, fmt.Errorf("fts: load multi-index snapshot: %w", err)
	}

	loaded := &LoadedMultiIndexSnapshot{
		Fields:          make(map[string]LoadedIndexSnapshot, len(envelope.Fields)),
		CollectionStats: envelope.CollectionStats,
		Registry:        append([]document.ID(nil), envelope.Registry...),
		Tombstones:      append([]uint64(nil), envelope.Tombstones...),
		Pipelines:       clonePipelineDescriptors(envelope.Pipelines),
		KeyGenerator:    cloneKeyGeneratorDescriptor(envelope.KeyGenerator),
	}
	for _, field := range envelope.Fields {
		if field.FieldName == "" {
			return nil, fmt.Errorf("fts: load multi-index snapshot: empty field name")
		}
		if field.IndexName == "" {
			return nil, fmt.Errorf("fts: load multi-index snapshot: empty index codec name for field %q", field.FieldName)
		}

		indexCodec, ok := registry.indexCodecByName(field.IndexName)
		if !ok {
			return nil, fmt.Errorf("fts: load multi-index snapshot: unknown index codec %q for field %q", field.IndexName, field.FieldName)
		}

		index, err := indexCodec.load(bytes.NewReader(field.Payload))
		if err != nil {
			return nil, fmt.Errorf("fts: load multi-index snapshot: decode field %q with codec %q: %w", field.FieldName, field.IndexName, err)
		}

		loaded.Fields[field.FieldName] = LoadedIndexSnapshot{IndexName: field.IndexName, Index: index}
	}

	return loaded, nil
}

func (r *SnapshotRegistry) SaveFilterSnapshot(w io.Writer, filterName string, filter Filter) error {
	if w == nil {
		return fmt.Errorf("fts: save filter snapshot: nil writer")
	}
	if filter == nil {
		return fmt.Errorf("fts: save filter snapshot: nil filter")
	}
	if filterName == "" {
		return fmt.Errorf("fts: save filter snapshot: empty filter name")
	}

	if buildable, ok := filter.(BuildableFilter); ok {
		if err := buildable.Build(); err != nil {
			return fmt.Errorf("fts: save filter snapshot: build filter %q: %w", filterName, err)
		}
	}

	filterCodec, ok := r.filterCodecByName(filterName)
	if !ok {
		return fmt.Errorf("fts: save filter snapshot: unknown filter codec %q", filterName)
	}

	var filterPayload bytes.Buffer
	if err := filterCodec.save(filter, &filterPayload); err != nil {
		return fmt.Errorf("fts: save filter snapshot: encode filter %q: %w", filterName, err)
	}

	envelope := filterEnvelope{
		Version:       filterSnapshotVersion,
		FilterName:    filterName,
		FilterPayload: filterPayload.Bytes(),
	}

	if err := gob.NewEncoder(w).Encode(envelope); err != nil {
		return fmt.Errorf("fts: save filter snapshot: encode envelope: %w", err)
	}

	return nil
}

func (registry *SnapshotRegistry) LoadFilterSnapshot(reader io.Reader) (*LoadedFilterSnapshot, error) {
	if registry == nil {
		return nil, fmt.Errorf("fts: load filter snapshot: nil registry")
	}
	if reader == nil {
		return nil, fmt.Errorf("fts: load filter snapshot: nil reader")
	}

	var envelope filterEnvelope
	if err := gob.NewDecoder(reader).Decode(&envelope); err != nil {
		return nil, fmt.Errorf("fts: load filter snapshot: decode envelope: %w", err)
	}

	if envelope.Version != filterSnapshotVersion {
		return nil, fmt.Errorf("fts: load filter snapshot: unsupported version %d", envelope.Version)
	}
	if envelope.FilterName == "" {
		return nil, fmt.Errorf("fts: load filter snapshot: empty filter name")
	}

	filterCodec, ok := registry.filterCodecByName(envelope.FilterName)
	if !ok {
		return nil, fmt.Errorf("fts: load filter snapshot: unknown filter codec %q", envelope.FilterName)
	}

	filter, err := filterCodec.load(bytes.NewReader(envelope.FilterPayload))
	if err != nil {
		return nil, fmt.Errorf("fts: load filter snapshot: decode filter %q: %w", envelope.FilterName, err)
	}

	return &LoadedFilterSnapshot{FilterName: envelope.FilterName, Filter: filter}, nil
}

func (r *SnapshotRegistry) indexCodecByName(name string) (indexSnapshotCodec, bool) {
	if r == nil {
		return indexSnapshotCodec{}, false
	}
	r.mu.RLock()
	codec, ok := r.indexSnapshotCodecs[name]
	r.mu.RUnlock()
	return codec, ok
}

func (r *SnapshotRegistry) filterCodecByName(name string) (filterSnapshotCodec, bool) {
	if r == nil {
		return filterSnapshotCodec{}, false
	}
	r.mu.RLock()
	codec, ok := r.filterSnapshotCodecs[name]
	r.mu.RUnlock()
	return codec, ok
}

func cloneKeyGeneratorDescriptor(descriptor *KeyGeneratorDescriptor) *KeyGeneratorDescriptor {
	if descriptor == nil {
		return nil
	}
	cloned := *descriptor
	return &cloned
}

func clonePipelineDescriptors(descriptors map[string]PipelineDescriptor) map[string]PipelineDescriptor {
	if descriptors == nil {
		return nil
	}
	cloned := make(map[string]PipelineDescriptor, len(descriptors))
	for fieldName, descriptor := range descriptors {
		cloned[fieldName] = descriptor
	}
	return cloned
}
