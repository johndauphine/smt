package migration

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

const MaxEvidenceBytes = 32 << 20
const evidenceManifestVersion = 1

type EvidenceManifest struct {
	Version             int
	RunID, BundleSHA256 string
	Files               map[string]string
}

type EvidenceTrust struct {
	// Independent means obtained separately from the bundle, such as from
	// the original run output or an administrator's verification key.
	Digest    string
	PublicKey ed25519.PublicKey
}

type LoadedEvidence struct {
	Bundle        Bundle
	Digest        string
	Authenticated bool
}

type FileArtifacts struct {
	path   string
	signer ed25519.PrivateKey
}

func NewFileArtifacts(path string, signer ed25519.PrivateKey) (*FileArtifacts, error) {
	if !filepath.IsAbs(path) || (len(signer) != 0 && len(signer) != ed25519.PrivateKeySize) {
		return nil, fmt.Errorf("evidence requires an absolute private directory and valid optional signer")
	}
	root, err := openPrivateRoot(path, true)
	if err != nil {
		return nil, err
	}
	_ = root.Close()
	return &FileArtifacts{filepath.Clean(path), bytes.Clone(signer)}, nil
}

func openPrivateRoot(path string, create bool) (*os.Root, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("private directory must be absolute")
	}
	if create {
		if err := os.MkdirAll(path, 0700); err != nil {
			return nil, err
		}
	}
	stat, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("could not open private evidence directory: %w", err)
	}
	if !stat.IsDir() || stat.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("private directory must exist with no group or public access")
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	current, err := root.Stat(".")
	if err != nil || !os.SameFile(stat, current) || current.Mode().Perm()&0077 != 0 {
		_ = root.Close()
		return nil, fmt.Errorf("private directory changed during open")
	}
	return root, nil
}

func ensurePrivateDir(root *os.Root, name string) error {
	if err := root.Mkdir(name, 0700); err != nil && !os.IsExist(err) {
		return err
	}
	stat, err := root.Lstat(name)
	if err != nil || !stat.IsDir() || stat.Mode().Perm()&0077 != 0 {
		return fmt.Errorf("evidence directory is not private")
	}
	return nil
}

func savePrivate(root *os.Root, name string, data []byte) error {
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(data)
	syncErr := file.Sync()
	return errors.Join(writeErr, syncErr, file.Close())
}

func syncEvidenceDir(root *os.Root, name string) error {
	dir, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func loadPrivate(root *os.Root, name string, max int64) ([]byte, error) {
	stat, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !stat.Mode().IsRegular() || stat.Mode().Perm()&0077 != 0 || stat.Size() > max {
		return nil, fmt.Errorf("evidence file is not a bounded private regular file")
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(stat, opened) {
		return nil, fmt.Errorf("evidence file changed during read")
	}
	raw, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil || int64(len(raw)) > max {
		return nil, fmt.Errorf("bounded evidence read failed")
	}
	return raw, nil
}

func (a *FileArtifacts) Save(ctx context.Context, id, encoded string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !runIDPattern.MatchString(id) || len(encoded) > MaxEvidenceBytes {
		return fmt.Errorf("invalid evidence ID or size")
	}
	b, err := decodeEvidence([]byte(encoded))
	if err != nil || b.Report.RunID != id {
		return fmt.Errorf("invalid run evidence")
	}
	root, err := openPrivateRoot(a.path, false)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := ensurePrivateDir(root, "runs"); err != nil {
		return err
	}
	run := filepath.Join("runs", id)
	// A run ID is claimed exactly once. Publish the entire evidence directory
	// with one rename, after every file has been written and synced.
	if err := root.Mkdir(run, 0700); err != nil {
		return err
	}
	stage := filepath.Join(run, ".staging-"+uuid.NewString())
	if err := root.Mkdir(stage, 0700); err != nil {
		return err
	}
	defer root.RemoveAll(stage)

	files, err := evidenceProjections(b)
	if err != nil {
		return err
	}
	files["bundle.json"] = []byte(encoded)
	manifest := EvidenceManifest{Version: evidenceManifestVersion, RunID: id, BundleSHA256: sha(encoded), Files: make(map[string]string)}
	for name, data := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(data) > MaxEvidenceBytes {
			return fmt.Errorf("evidence artifact exceeds the read limit")
		}
		if err := savePrivate(root, filepath.Join(stage, name), data); err != nil {
			return err
		}
		manifest.Files[name] = sha(string(data))
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if err := savePrivate(root, filepath.Join(stage, "manifest.json"), raw); err != nil {
		return err
	}
	if len(a.signer) != 0 {
		sig := ed25519.Sign(a.signer, raw)
		if err := savePrivate(root, filepath.Join(stage, "manifest.ed25519"), []byte(hex.EncodeToString(sig))); err != nil {
			return err
		}
	}
	if err := syncEvidenceDir(root, stage); err != nil {
		return err
	}
	if err := root.Rename(stage, filepath.Join(run, "ai")); err != nil {
		return err
	}
	return errors.Join(syncEvidenceDir(root, run), syncEvidenceDir(root, "runs"))
}

// evidenceProjections derives the complete artifact set from the canonical bundle.
// The authenticated bundle version determines the Markdown representation.
func evidenceProjections(b Bundle) (map[string][]byte, error) {
	report, err := json.Marshal(b.Report)
	if err != nil {
		return nil, err
	}
	files := map[string][]byte{"report.json": report, "report.md": evidenceMarkdown(b)}
	if b.Report.Outcome == VerifiedForSuite {
		script, err := VerifiedSQL(b)
		if err != nil {
			return nil, err
		}
		files["selected.sql"] = []byte(script)
	} else if b.Report.Outcome == DraftOnly && b.DraftScript != "" && b.Report.Selected == nil {
		files["draft.sql"] = []byte(b.DraftScript)
	}
	return files, nil
}

func supportedBundleVersion(version int) bool {
	return version == BundleVersion || version == previousBundleVersion || version == olderBundleVersion || version == legacyBundleVersion
}

func decodeEvidence(raw []byte) (Bundle, error) {
	var b Bundle
	if err := strictEvidenceJSON(raw, &b); err != nil || !supportedBundleVersion(b.Version) || !runIDPattern.MatchString(b.Report.RunID) {
		return Bundle{}, fmt.Errorf("invalid or incompatible evidence bundle")
	}
	return b, nil
}

func strictEvidenceJSON(raw []byte, dst any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return fmt.Errorf("trailing evidence data")
	}
	return nil
}

// LoadEvidence verifies manifest and file hashes. Authentication requires
// an independent digest or verification key. An unsigned report can still be
// read offline, but it cannot authorize model-free scratch replay.
func LoadEvidence(dir string, trust EvidenceTrust) (LoadedEvidence, error) {
	root, err := openPrivateRoot(dir, false)
	if err != nil {
		return LoadedEvidence{}, err
	}
	defer root.Close()
	manifestBytes, err := loadPrivate(root, "manifest.json", 16<<10)
	if err != nil {
		return LoadedEvidence{}, err
	}
	var manifest EvidenceManifest
	if strictEvidenceJSON(manifestBytes, &manifest) != nil || manifest.Version != evidenceManifestVersion ||
		!digestHex(manifest.BundleSHA256) || manifest.Files["bundle.json"] != manifest.BundleSHA256 {
		return LoadedEvidence{}, fmt.Errorf("invalid evidence manifest")
	}
	authenticated, err := verifyEvidenceTrust(root, trust, manifestBytes, manifest.BundleSHA256)
	if err != nil {
		return LoadedEvidence{}, err
	}
	bundleBytes, err := loadPrivate(root, "bundle.json", MaxEvidenceBytes)
	if err != nil || sha(string(bundleBytes)) != manifest.BundleSHA256 {
		return LoadedEvidence{}, fmt.Errorf("evidence bundle digest mismatch")
	}
	b, err := decodeEvidence(bundleBytes)
	if err != nil || b.Report.RunID != manifest.RunID || jsonDigest(b) != manifest.BundleSHA256 {
		return LoadedEvidence{}, fmt.Errorf("manifest and canonical bundle disagree")
	}
	expected, err := evidenceProjections(b)
	if err != nil {
		return LoadedEvidence{}, fmt.Errorf("invalid evidence artifacts")
	}
	if len(manifest.Files) != 1+len(expected) {
		return LoadedEvidence{}, fmt.Errorf("evidence manifest does not list the complete artifact set")
	}
	for name, projected := range expected {
		digest := manifest.Files[name]
		if sha(string(projected)) != digest {
			return LoadedEvidence{}, fmt.Errorf("evidence artifact disagrees with the canonical bundle")
		}
		raw, err := loadPrivate(root, name, MaxEvidenceBytes)
		if err != nil || sha(string(raw)) != digest {
			return LoadedEvidence{}, fmt.Errorf("evidence artifact digest mismatch")
		}
	}
	return LoadedEvidence{b, manifest.BundleSHA256, authenticated}, nil
}

func verifyEvidenceTrust(root *os.Root, trust EvidenceTrust, manifest []byte, digest string) (bool, error) {
	if trust.Digest != "" && (!digestHex(trust.Digest) || !strings.EqualFold(trust.Digest, digest)) {
		return false, fmt.Errorf("bundle does not match the independently trusted digest")
	}
	if len(trust.PublicKey) != 0 {
		raw, err := loadPrivate(root, "manifest.ed25519", ed25519.SignatureSize*2)
		if err != nil {
			return false, fmt.Errorf("evidence signature is unavailable")
		}
		sig, err := hex.DecodeString(string(raw))
		if err != nil || len(trust.PublicKey) != ed25519.PublicKeySize || !ed25519.Verify(trust.PublicKey, manifest, sig) {
			return false, fmt.Errorf("evidence signature failed independent key verification")
		}
	}
	return trust.Digest != "" || len(trust.PublicKey) != 0, nil
}

// LoadStandaloneEvidence reads a portable bundle. A supplied independent
// digest authenticates it without needing the local run directory.
func LoadStandaloneEvidence(path string, trust EvidenceTrust) (LoadedEvidence, error) {
	if len(trust.PublicKey) != 0 {
		return LoadedEvidence{}, fmt.Errorf("signature verification requires the run evidence directory")
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return LoadedEvidence{}, err
	}
	defer root.Close()
	raw, err := loadPrivate(root, filepath.Base(path), MaxEvidenceBytes)
	if err != nil {
		return LoadedEvidence{}, err
	}
	b, err := decodeEvidence(raw)
	if err != nil {
		return LoadedEvidence{}, err
	}
	digest := jsonDigest(b)
	if trust.Digest != "" && digest != sha(string(raw)) {
		return LoadedEvidence{}, fmt.Errorf("standalone evidence is not the canonical bundle")
	}
	if trust.Digest != "" && (!digestHex(trust.Digest) || !strings.EqualFold(trust.Digest, digest)) {
		return LoadedEvidence{}, fmt.Errorf("bundle does not match the independently trusted digest")
	}
	return LoadedEvidence{b, digest, trust.Digest != ""}, nil
}

func VerifiedSQL(b Bundle) (string, error) {
	if b.Report.Outcome != VerifiedForSuite || !validReplayBundle(b) || !matchingPriorReplay(b) {
		return "", fmt.Errorf("complete matching replay evidence is required for selected SQL")
	}
	return b.Report.Attempts[*b.Report.Selected].Script, nil
}

func matchingPriorReplay(b Bundle) bool {
	r := b.Report
	return r.Selected != nil && *r.Selected >= 0 && *r.Selected < len(r.Attempts) &&
		r.Replay != nil && b.ReplayBuild == b.SourceBuild && jsonDigest(b.ReplaySource) == jsonDigest(b.Source) &&
		jsonDigest(*r.Replay) == jsonDigest(r.Attempts[*r.Selected])
}

func CheckReplayEvidence(b Bundle, digest string) error {
	if !digestHex(digest) || !strings.EqualFold(jsonDigest(b), digest) || !supportedBundleVersion(b.Version) || !validReplayBundle(b) || !matchingPriorReplay(b) {
		return &RunError{StageReplay, "bundle_digest_version_or_evidence_invalid"}
	}
	return nil
}
