// Package checksum wraps CRC-32C (Castagnoli) with the masking scheme used to
// protect checksums that are themselves stored inside checksummed data.
package checksum

import "hash/crc32"

var table = crc32.MakeTable(crc32.Castagnoli)

const maskDelta = 0xa282ead8

// Sum returns the CRC-32C of data.
func Sum(data []byte) uint32 {
	return crc32.Checksum(data, table)
}

// Update extends a running checksum with more data.
func Update(crc uint32, data []byte) uint32 {
	return crc32.Update(crc, table, data)
}

// Mask rotates and offsets a checksum so that a CRC of data that embeds a CRC
// does not degenerate.
func Mask(crc uint32) uint32 {
	return ((crc >> 15) | (crc << 17)) + maskDelta
}

// Unmask reverses Mask.
func Unmask(masked uint32) uint32 {
	rot := masked - maskDelta
	return (rot >> 17) | (rot << 15)
}
