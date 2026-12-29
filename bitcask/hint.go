package bitcask

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/barathraj048/kvgo/internal/fsutil"
	"github.com/barathraj048/kvgo/internal/record"
)

const hintEntirySize = 1 + 8 + 8 + 4 + 4 //hintEntrySize is the sum of kind,

var castagnoli = crc32.MakeTable(crc32.Castagnoli)
var errBadHint = errors.New("Bitcask: bad hint file")

func hintName(dir string, id uint32) string {
	return filepath.Join(dir, fmt.Sprintf("%08d.hint", id))
}

type hintEntry struct {
	kind record.Kind
	key  []byte
	pos  Pos
}

func appendHint(dst []byte, kind record.Kind, key []byte, pos Pos) []byte {
	dst = append(dst, byte(kind))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(pos.Seg))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(pos.Off))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(pos.Len))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(key)))
	return append(dst, key...)
}

func writeHint(path string, entries []byte) error {
	buf := binary.LittleEndian.AppendUint32(entries, crc32.Checksum(entries, castagnoli))
	return fsutil.WriteFileAtomic(path, buf)
}

func readHintpath(path string) ([]hintEntry, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(data) < 4 {
		return nil, fmt.Errorf("%w: %s is %d bytes", errBadHint, path, len(data))
	}

	body, sum := data[:len(data)-4], binary.LittleEndian.Uint32(data[len(data)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return nil, fmt.Errorf("%w: %s :checksum missmatch", errBadHint, path)
	}
	var entries []hintEntry
	if len(body) > 0 {
		if len(body) < hintEntirySize {
			return nil, fmt.Errorf("%w :%s: entry cut short", errBadHint, path)
		}
		e := hintEntry{
			kind: record.Kind(body[0]),
			pos: Pos{
				Seq: binary.LittleEndian.Uint64(body[1:9]),
				Off: int64(binary.LittleEndian.Uint64(body[9:17])),
				Len: binary.LittleEndian.Uint32(data[17:21]),
			},
		}
		keyLen := binary.LittleEndian.Uint32(body[21:25])
		body = body[hintEntirySize:]
		if e.kind > record.KindDelete || int64(keyLen) > int64(len(body)) {
			return nil, fmt.Errorf("%w: %s: impossible entry", errBadHint, path)
		}
		e.key, body = body[:keyLen], body[keyLen:]
		entries = append(entries, e)
	}
	return entries, nil
}
