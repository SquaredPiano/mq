package raft

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const (
	metaFileName     = "raft.meta"
	logFileName      = "raft.log"
	membersFileName  = "raft.members"
	magic            = uint32(0x3BC2A94F)
	headerSize       = 16
	metaMagic        = uint32(0xBE516C01)
	metaSize         = metaMagicSize
	membersMagic     = uint32(0x4D454D52)
	membersStageName = "raft.members.stage"
)

const metaMagicSize = 4 + 8 + 4 + sha256.Size

type MembershipSnap struct {
	Peers         []PeerSpec `json:"peers"`
	Voter         []bool     `json:"voter"`
	JointVoters   []bool     `json:"joint_voters,omitempty"`
	JointConfig   bool       `json:"joint_config,omitempty"`
	ConfigVersion uint64     `json:"config_version,omitempty"`
}

func (s *FileStorage) LoadMembershipSnap() (*MembershipSnap, error) {
	path := filepath.Join(s.dir, membersFileName)
	body, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if uint64(len(body)) < 4+8+4+sha256.Size {
		return nil, errors.New("raft.members is too small")
	}
	if binary.LittleEndian.Uint32(body[:4]) != membersMagic {
		return nil, errors.New("raft.members has invalid magic")
	}
	length := uint64(binary.LittleEndian.Uint64(body[4:12]))
	end := uint64(12) + length
	if end+sha256.Size > uint64(len(body)) {
		return nil, errors.New("raft.members has invalid length")
	}
	payload := body[12:end]
	digest := sha256.Sum256(payload)
	if !bytes.Equal(body[end:], digest[:]) {
		return nil, errors.New("raft.members checksum mismatch")
	}
	var snap MembershipSnap
	if _, err := snap.UnmarshalBinary(payload); err != nil {
		return nil, err
	}
	return &snap, nil
}

func (s *FileStorage) WriteMembershipSnap(snap MembershipSnap) error {
	payload, err := snap.MarshalBinary()
	if err != nil {
		return err
	}
	body := make([]byte, 0, 4+8+len(payload)+sha256.Size)
	hdr := make([]byte, 4)
	binary.LittleEndian.PutUint32(hdr, membersMagic)
	body = append(body, hdr...)
	var lengthBytes [8]byte
	binary.LittleEndian.PutUint64(lengthBytes[:], uint64(len(payload)))
	body = append(body, lengthBytes[:]...)
	body = append(body, payload...)
	digest := sha256.Sum256(body)
	body = append(body, digest[:]...)

	stage := filepath.Join(s.dir, membersStageName)
	final := filepath.Join(s.dir, membersFileName)
	file, err := os.OpenFile(stage, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(body); err != nil {
		_ = file.Close()
		_ = os.Remove(stage)
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(stage)
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(stage)
		return err
	}
	if err := os.Rename(stage, final); err != nil {
		return err
	}
	return syncDir(s.dir)
}

func (s MembershipSnap) MarshalBinary() ([]byte, error) {
	var buf []byte
	buf = appendInt16(buf, int16(len(s.Peers)))
	for _, peer := range s.Peers {
		buf = appendInt16(buf, int16(peer.Index))
		buf = appendString(buf, peer.URL)
	}
	buf = appendInt16(buf, int16(len(s.Voter)))
	for _, vot := range s.Voter {
		if vot {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
	}
	buf = appendInt16(buf, int16(len(s.JointVoters)))
	for _, vot := range s.JointVoters {
		if vot {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
	}
	if s.JointConfig {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = appendUint64(buf, s.ConfigVersion)
	return buf, nil
}

func appendUint64(buf []byte, v uint64) []byte {
	for i := 0; i < 8; i++ {
		buf = append(buf, byte(v>>(8*i)))
	}
	return buf
}

func (s *MembershipSnap) UnmarshalBinary(body []byte) (int, error) {
	s.Peers = nil
	s.Voter = nil
	s.JointVoters = nil
	s.JointConfig = false
	s.ConfigVersion = 1
	n, err := readInt16(body, 0)
	if err != nil {
		return 0, err
	}
	pos := 2
	for i := int16(0); i < n; i++ {
		peer := PeerSpec{}
		v, err := readInt16(body, pos)
		if err != nil {
			return 0, err
		}
		peer.Index = int(v)
		pos += 2
		peer.URL, pos, err = readString(body, pos)
		if err != nil {
			return 0, err
		}
		s.Peers = append(s.Peers, peer)
	}
	n, err = readInt16(body, pos)
	if err != nil {
		return 0, err
	}
	pos += 2
	for i := int16(0); i < n; i++ {
		if body[pos] != 0 && body[pos] != 1 {
			return 0, errors.New("invalid voter bit")
		}
		s.Voter = append(s.Voter, body[pos] == 1)
		pos++
	}
	n, err = readInt16(body, pos)
	if err != nil {
		return 0, err
	}
	pos += 2
	for i := int16(0); i < n; i++ {
		if body[pos] != 0 && body[pos] != 1 {
			return 0, errors.New("invalid joint voter bit")
		}
		s.JointVoters = append(s.JointVoters, body[pos] == 1)
		pos++
	}
	if pos >= len(body) {
		return pos, nil
	}
	s.JointConfig = body[pos] == 1
	pos++
	if pos+8 <= len(body) {
		s.ConfigVersion = binary.LittleEndian.Uint64(body[pos : pos+8])
		pos += 8
	}
	return pos, nil
}

func appendInt16(buf []byte, v int16) []byte {
	var b [2]byte
	binary.LittleEndian.PutUint16(b[:], uint16(v))
	return append(buf, b[:]...)
}

func appendString(buf []byte, s string) []byte {
	if s == "" {
		return appendInt16(buf, 0)
	}
	buf = appendInt16(buf, int16(len(s)))
	return append(buf, []byte(s)...)
}

func readInt16(body []byte, pos int) (int16, error) {
	if pos+2 > len(body) {
		return 0, errors.New("read int16 out of range")
	}
	return int16(binary.LittleEndian.Uint16(body[pos : pos+2])), nil
}

func readString(body []byte, pos int) (string, int, error) {
	n, err := readInt16(body, pos)
	if err != nil {
		return "", pos, err
	}
	pos += 2
	if n == 0 {
		return "", pos, nil
	}
	if pos+int(n) > len(body) {
		return "", pos, errors.New("read string out of range")
	}
	return string(body[pos : pos+int(n)]), pos + int(n), nil
}

type FileStorage struct {
	dir string
	log *os.File
}

type snapshotData struct {
	index uint64
	term  uint64
	data  []byte
}

const snapshotFileName = "raft.snap"

func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if len(name) > 11 && (name[:11] == ".raft-meta-" || len(name) > 10 && name[:10] == ".raft-log-") {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
	file, err := os.OpenFile(filepath.Join(dir, logFileName), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	return &FileStorage{dir: dir, log: file}, nil
}

func (s *FileStorage) LoadMeta() (uint64, int, error) {
	body, err := os.ReadFile(filepath.Join(s.dir, metaFileName))
	if errors.Is(err, os.ErrNotExist) {
		return 0, -1, nil
	}
	if err != nil {
		return 0, -1, err
	}
	if len(body) != metaMagicSize {
		return 0, -1, fmt.Errorf("raft.meta has %d bytes, want %d", len(body), metaMagicSize)
	}
	if binary.LittleEndian.Uint32(body[:4]) != metaMagic {
		return 0, -1, errors.New("raft.meta magic is invalid")
	}
	stored := body[metaMagicSize-sha256.Size:]
	digest := sha256.Sum256(body[:metaMagicSize-sha256.Size])
	if !bytes.Equal(stored, digest[:]) {
		return 0, -1, errors.New("raft.meta checksum mismatch")
	}
	term := binary.LittleEndian.Uint64(body[4:12])
	votedFor := int(int32(binary.LittleEndian.Uint32(body[12:16])))
	return term, votedFor, nil
}

func syncDir(directory string) error {
	directoryFile, err := os.Open(directory)
	if err != nil {
		return err
	}
	return errors.Join(directoryFile.Sync(), directoryFile.Close())
}

func (s *FileStorage) SaveMeta(term uint64, votedFor int) error {
	body := make([]byte, metaMagicSize)
	binary.LittleEndian.PutUint32(body[:4], metaMagic)
	binary.LittleEndian.PutUint64(body[4:12], term)
	binary.LittleEndian.PutUint32(body[12:16], uint32(int32(votedFor)))
	digest := sha256.Sum256(body[:metaMagicSize-sha256.Size])
	copy(body[metaMagicSize-sha256.Size:], digest[:])
	stage, err := os.CreateTemp(s.dir, ".raft-meta-*")
	if err != nil {
		return err
	}
	stagePath := stage.Name()
	if _, err := stage.Write(body); err != nil {
		_ = stage.Close()
		_ = os.Remove(stagePath)
		return err
	}
	if err := stage.Sync(); err != nil {
		_ = stage.Close()
		_ = os.Remove(stagePath)
		return err
	}
	if err := stage.Close(); err != nil {
		_ = os.Remove(stagePath)
		return err
	}
	if err := os.Rename(stagePath, filepath.Join(s.dir, metaFileName)); err != nil {
		return err
	}
	return syncDir(s.dir)
}

func encodeFrame(entry Entry) []byte {
	frame := make([]byte, headerSize+len(entry.Command)+4)
	binary.LittleEndian.PutUint32(frame[:4], magic)
	binary.LittleEndian.PutUint64(frame[4:12], entry.Term)
	binary.LittleEndian.PutUint32(frame[12:16], uint32(len(entry.Command)))
	copy(frame[headerSize:headerSize+len(entry.Command)], entry.Command)
	checksum := crc32.ChecksumIEEE(frame[:headerSize+len(entry.Command)])
	binary.LittleEndian.PutUint32(frame[headerSize+len(entry.Command):], checksum)
	return frame
}

type SnapshotRecord struct {
	Index uint64
	Term  uint64
	Data  []byte
}

func (s *FileStorage) LoadSnapshot() (*SnapshotRecord, error) {
	body, err := os.ReadFile(filepath.Join(s.dir, snapshotFileName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if uint64(len(body)) < 4+8+8+4+sha256.Size {
		return nil, errors.New("raft.snap is too small")
	}
	if string(body[:4]) != "snap" {
		return nil, errors.New("raft.snap has invalid magic")
	}
	index := binary.LittleEndian.Uint64(body[4:12])
	term := binary.LittleEndian.Uint64(body[12:20])
	length := uint64(binary.LittleEndian.Uint32(body[20:24]))
	end := uint64(24) + length
	if end+4+sha256.Size > uint64(len(body)) {
		return nil, errors.New("raft.snap declares an oversized payload")
	}
	payload := body[24 : 24+length]
	crc := binary.LittleEndian.Uint32(body[24+length : 24+length+4])
	if crc32.ChecksumIEEE(body[:24+length]) != crc {
		return nil, errors.New("raft.snap has a bad checksum")
	}
	digest := sha256.Sum256(body[:24+length+4])
	if !bytes.Equal(body[24+length+4:], digest[:]) {
		return nil, errors.New("raft.snap digest mismatch")
	}
	return &SnapshotRecord{
		Index: index,
		Term:  term,
		Data:  append([]byte(nil), payload...),
	}, nil
}

func (s *FileStorage) WriteSnapshot(record SnapshotRecord) error {
	hdr := make([]byte, 24)
	copy(hdr[:4], "snap")
	binary.LittleEndian.PutUint64(hdr[4:12], record.Index)
	binary.LittleEndian.PutUint64(hdr[12:20], record.Term)
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(record.Data)))
	frame := append([]byte{}, hdr...)
	frame = append(frame, record.Data...)
	crc := crc32.ChecksumIEEE(frame)

	crcBytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(crcBytes, crc)
	frame = append(frame, crcBytes...)
	digest := sha256.Sum256(frame)
	frame = append(frame, digest[:]...)
	final := filepath.Join(s.dir, snapshotFileName)
	stage := filepath.Join(s.dir, snapshotFileName+".stage")
	file, err := os.OpenFile(stage, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(frame); err != nil {
		_ = file.Close()
		_ = os.Remove(stage)
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(stage)
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(stage)
		return err
	}
	if err := os.Rename(stage, final); err != nil {
		return err
	}
	return syncDir(s.dir)
}

func (s *FileStorage) TruncatePrefix(count uint64) error {
	if count == 0 {
		return nil
	}
	current, err := s.Load()
	if err != nil {
		return err
	}
	if uint64(len(current)) <= count {
		_ = s.log.Close()
		if err := os.Truncate(filepath.Join(s.dir, logFileName), 0); err != nil {
			return fmt.Errorf("truncate raft log prefix: %w", err)
		}
		file, err := os.OpenFile(filepath.Join(s.dir, logFileName), os.O_RDWR|os.O_CREATE, 0o600)
		if err != nil {
			return err
		}
		s.log = file
		if err := syncDir(s.dir); err != nil {
			return err
		}
		return nil
	}
	kept := current[count:]
	tmp := filepath.Join(s.dir, logFileName+".tmp")
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	for _, entry := range kept {
		if _, err := file.Write(encodeFrame(entry)); err != nil {
			_ = file.Close()
			_ = os.Remove(tmp)
			return err
		}
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, filepath.Join(s.dir, logFileName)); err != nil {
		return err
	}
	if err := syncDir(s.dir); err != nil {
		return err
	}
	_ = s.log.Close()
	log, err := os.OpenFile(filepath.Join(s.dir, logFileName), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	s.log = log
	return nil
}

func (s *FileStorage) Load() ([]Entry, error) {
	stat, err := s.log.Stat()
	if err != nil {
		return nil, err
	}
	if stat.Size() == 0 {
		return nil, nil
	}
	if _, err := s.log.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	buffer := make([]byte, stat.Size())
	if _, err := io.ReadFull(s.log, buffer); err != nil {
		return nil, err
	}
	var entries []Entry
	var position uint64
	for position < uint64(len(buffer)) {
		remaining := uint64(len(buffer)) - position
		if remaining < headerSize {
			break
		}
		stored := buffer[position : position+headerSize]
		if binary.LittleEndian.Uint32(stored[:4]) != magic {
			break
		}
		payloadLength := uint64(binary.LittleEndian.Uint32(stored[12:16]))
		if payloadLength > uint64(1)<<40 {
			return nil, fmt.Errorf("raft log frame at offset %d declares %d bytes", position, payloadLength)
		}
		end := position + headerSize + payloadLength + 4
		if end > uint64(len(buffer)) {
			break
		}
		payload := buffer[position+headerSize : position+headerSize+payloadLength]
		checksum := binary.LittleEndian.Uint32(buffer[position+headerSize+payloadLength : end])
		if crc32.ChecksumIEEE(buffer[position:position+headerSize+payloadLength]) != checksum {
			return nil, fmt.Errorf("raft log frame at offset %d has a bad checksum", position)
		}
		entries = append(entries, Entry{
			Term:    binary.LittleEndian.Uint64(stored[4:12]),
			Command: append([]byte(nil), payload...),
		})
		position = end
	}
	if position < uint64(len(buffer)) {
		if position == 0 {
			return nil, fmt.Errorf("raft log is corrupt; refusing to open with %d bytes", len(buffer))
		}
		if err := s.log.Truncate(int64(position)); err != nil {
			return nil, fmt.Errorf("truncate torn raft log tail: %w", err)
		}
		if err := s.log.Sync(); err != nil {
			return nil, err
		}
		if err := syncDir(s.dir); err != nil {
			return nil, err
		}
	}
	if _, err := s.log.Seek(0, io.SeekEnd); err != nil {
		return nil, err
	}
	return entries, nil
}

func (s *FileStorage) Append(entry Entry, index uint64) error {
	if _, err := s.log.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	if _, err := s.log.Write(encodeFrame(entry)); err != nil {
		return err
	}
	return s.log.Sync()
}

func (s *FileStorage) TruncateFrom(index uint64) error {
	current, err := s.Load()
	if err != nil {
		return err
	}
	if index >= uint64(len(current)) {
		return nil
	}
	tmp := filepath.Join(s.dir, logFileName+".tmp")
	stage, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	for currentIndex, entry := range current {
		if uint64(currentIndex) >= index {
			break
		}
		if _, err := stage.Write(encodeFrame(entry)); err != nil {
			_ = stage.Close()
			_ = os.Remove(tmp)
			return err
		}
	}
	if err := stage.Sync(); err != nil {
		_ = stage.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := stage.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, filepath.Join(s.dir, logFileName)); err != nil {
		return err
	}
	if err := syncDir(s.dir); err != nil {
		return err
	}
	log, err := os.OpenFile(filepath.Join(s.dir, logFileName), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	_ = s.log.Close()
	s.log = log
	return nil
}

func (s *FileStorage) Close() error {
	return s.log.Close()
}

type MemoryStorage struct {
	term    uint64
	voted   int
	meta    bool
	lo      []Entry
	snap    *snapshotData
	members *MembershipSnap
}

func (m *MemoryStorage) LoadSnapshot() (*SnapshotRecord, error) {
	if m.snap == nil {
		return nil, nil
	}
	return &SnapshotRecord{Index: m.snap.index, Term: m.snap.term, Data: append([]byte(nil), m.snap.data...)}, nil
}

func (m *MemoryStorage) WriteSnapshot(record SnapshotRecord) error {
	m.snap = &snapshotData{index: record.Index, term: record.Term, data: append([]byte(nil), record.Data...)}
	return nil
}

func (m *MemoryStorage) TruncatePrefix(count uint64) error {
	if count >= uint64(len(m.lo)) {
		m.lo = nil
		return nil
	}
	m.lo = m.lo[count:]
	return nil
}

func (m *MemoryStorage) LoadMeta() (uint64, int, error) {
	if !m.meta {
		return 0, -1, nil
	}
	return m.term, m.voted, nil
}

func (m *MemoryStorage) SaveMeta(term uint64, votedFor int) error {
	m.term = term
	m.voted = votedFor
	m.meta = true
	return nil
}

func (m *MemoryStorage) Load() ([]Entry, error) {
	entries := make([]Entry, len(m.lo))
	for i := range m.lo {
		entries[i] = Entry{Term: m.lo[i].Term, Command: append([]byte(nil), m.lo[i].Command...)}
	}
	return entries, nil
}

func (m *MemoryStorage) Append(entry Entry, index uint64) error {
	if index != uint64(len(m.lo))+1 {
		return fmt.Errorf("append index %d, want %d", index, len(m.lo)+1)
	}
	m.lo = append(m.lo, Entry{Term: entry.Term, Command: append([]byte(nil), entry.Command...)})
	return nil
}

func (m *MemoryStorage) TruncateFrom(index uint64) error {
	if index >= uint64(len(m.lo)) {
		return nil
	}
	m.lo = m.lo[:index]
	return nil
}

func (m *MemoryStorage) WriteMembershipSnap(snap MembershipSnap) error {
	m.members = &snap
	return nil
}

func (m *MemoryStorage) LoadMembershipSnap() (*MembershipSnap, error) {
	if m.members == nil {
		return nil, nil
	}
	snap := *m.members
	snap.Peers = append([]PeerSpec(nil), snap.Peers...)
	snap.Voter = append([]bool(nil), snap.Voter...)
	return &snap, nil
}

func (m *MemoryStorage) Close() error {
	return nil
}
