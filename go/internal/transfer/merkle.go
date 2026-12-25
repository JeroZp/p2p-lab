package transfer

import (
	"crypto/sha256"
	"fmt"
)

// MerkleTree stores every level of the tree.
// levels[0] are the leaves (chunk hashes); the last level holds only the root.
type MerkleTree struct {
	levels [][][32]byte
}

// Domain separation (RFC 6962): leaves and internal nodes are hashed with
// different prefixes, so a leaf can never be confused with an internal node.
func hashLeaf(leaf [32]byte) [32]byte {
	var buf [33]byte
	buf[0] = 0x00
	copy(buf[1:], leaf[:])
	return sha256.Sum256(buf[:])
}

func hashNode(left, right [32]byte) [32]byte {
	var buf [65]byte
	buf[0] = 0x01
	copy(buf[1:33], left[:])
	copy(buf[33:], right[:])
	return sha256.Sum256(buf[:])
}

// NewMerkleTree builds the tree bottom-up from the leaf hashes.
// If a level has an odd number of nodes, the last one is paired with itself.
func NewMerkleTree(leaves [][32]byte) (*MerkleTree, error) {
	if len(leaves) == 0 {
		return nil, fmt.Errorf("cannot build Merkle tree with zero leaves")
	}

	level := make([][32]byte, len(leaves))
	for i, l := range leaves {
		level[i] = hashLeaf(l)
	}
	levels := [][][32]byte{level}

	for len(level) > 1 {
		var next [][32]byte
		for i := 0; i < len(level); i += 2 {
			if i+1 == len(level) {
				next = append(next, level[i]) // odd node: carried up, never duplicated
				continue
			}
			next = append(next, hashNode(level[i], level[i+1]))
		}
		levels = append(levels, next)
		level = next
	}
	return &MerkleTree{levels: levels}, nil
}

// Root returns the single hash that commits to every chunk.
func (t *MerkleTree) Root() [32]byte {
	return t.levels[len(t.levels)-1][0]
}

// ProofStep is one sibling hash on the path from a leaf to the root.
type ProofStep struct {
	Hash   [32]byte `json:"hash"`
	IsLeft bool     `json:"is_left"` // true if the sibling sits on the left
}

// Proof returns the sibling hashes needed to prove leaf `index` is in the tree.
func (t *MerkleTree) Proof(index int) ([]ProofStep, error) {
	if index < 0 || index >= len(t.levels[0]) {
		return nil, fmt.Errorf("leaf index %d out of range", index)
	}

	var proof []ProofStep
	for _, level := range t.levels[:len(t.levels)-1] {
		sibling := index ^ 1
		if sibling < len(level) {
			proof = append(proof, ProofStep{Hash: level[sibling], IsLeft: sibling < index})
		}
		index /= 2
	}
	return proof, nil
}

// VerifyProof recomputes the root from a leaf and its proof.
// Needs no access to the tree, only the trusted root hash.
func VerifyProof(leaf [32]byte, proof []ProofStep, root [32]byte) bool {
	h := hashLeaf(leaf)
	for _, step := range proof {
		if step.IsLeft {
			h = hashNode(step.Hash, h)
		} else {
			h = hashNode(h, step.Hash)
		}
	}
	return h == root
}