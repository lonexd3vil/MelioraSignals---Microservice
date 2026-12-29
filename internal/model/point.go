// Package model holds the shapes Meliora Signals moves between its layers.
package model

// Point is one Analytics Engine data point.
//
// Analytics Engine accepts up to 20 blobs, 20 doubles and one index per write.
// The limits are enforced where a point is built, not where it is sent, so a
// malformed point never reaches the sink.
type Point struct {
	// Indexes is one value, the device id. With a second one the whole point is
	// dropped without an error.
	// They are not free: every distinct combination is cardinality.
	Indexes []string `json:"indexes,omitempty"`
	// Blobs are strings stored with the point.
	Blobs []string `json:"blobs,omitempty"`
	// Doubles are numeric values.
	Doubles []float64 `json:"doubles,omitempty"`
}

// Limits of one Analytics Engine write.
const (
	MaxBlobs   = 20
	MaxDoubles = 20
	MaxIndexes = 1
	// MaxPoints is what one call of the Worker may write.
	MaxPoints = 250
	// MaxBlobBytes is Analytics Engine's per-blob ceiling.
	MaxBlobBytes = 16 << 10
)

// Valid reports whether the point fits the dataset's shape.
func (p Point) Valid() bool {
	if len(p.Blobs) == 0 {
		return false
	}
	if len(p.Blobs) > MaxBlobs || len(p.Doubles) > MaxDoubles || len(p.Indexes) > MaxIndexes {
		return false
	}
	for _, blob := range p.Blobs {
		if len(blob) > MaxBlobBytes {
			return false
		}
	}
	return true
}
