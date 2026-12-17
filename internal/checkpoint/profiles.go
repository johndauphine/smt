package checkpoint

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/johndauphine/smt/internal/logging"
	"github.com/johndauphine/smt/internal/secrets"
)

const (
	masterKeyEnv     = "SMT_MASTER_KEY"
	profileCipherV1  = byte(1)
	minCipherPayload = 1 + 12 // version + nonce
)

type ProfileInfo struct {
	Name        string
	Description string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// SaveProfile stores an encrypted config profile.
func (s *State) SaveProfile(name, description string, config []byte) error {
	if name == "" {
		return fmt.Errorf("profile name is required")
	}

	enc, err := encryptProfile(name, config)
	if err != nil {
		return err
	}

	_, err = s.db.Exec(`
		INSERT INTO profiles (name, description, config_enc, created_at, updated_at)
		VALUES (?, ?, ?, `+sqliteUTCNow+`, `+sqliteUTCNow+`)
		ON CONFLICT(name) DO UPDATE SET
			description = excluded.description,
			config_enc = excluded.config_enc,
			updated_at = `+sqliteUTCNow+`
	`, name, description, enc)
	return err
}

// GetProfile returns the decrypted config for a profile.
func (s *State) GetProfile(name string) ([]byte, error) {
	return getProfile(s.db, name)
}

// ReadStoredProfile opens an existing DB in read-only mode. It does not
// initialize the state directory, migrate the schema, or update run history.
func ReadStoredProfile(dataDir, name string) ([]byte, error) {
	path, err := filepath.Abs(filepath.Join(dataDir, "migrate.db"))
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(path); err != nil {
		return nil, err
	}
	path = filepath.ToSlash(path)
	if runtime.GOOS == "windows" && filepath.VolumeName(path) != "" && path[0] != '/' {
		path = "/" + path
	}
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_pragma=busy_timeout(30000)"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return getProfile(db, name)
}

func getProfile(db *sql.DB, name string) ([]byte, error) {
	var enc []byte
	err := db.QueryRow(`SELECT config_enc FROM profiles WHERE name = ?`, name).Scan(&enc)
	if err != nil {
		return nil, err
	}
	return decryptProfile(name, enc)
}

// DeleteProfile removes a profile.
func (s *State) DeleteProfile(name string) error {
	_, err := s.db.Exec(`DELETE FROM profiles WHERE name = ?`, name)
	return err
}

// ListProfiles returns stored profile names with timestamps.
func (s *State) ListProfiles() ([]ProfileInfo, error) {
	rows, err := s.db.Query(`
		SELECT name, description, created_at, updated_at
		FROM profiles
		ORDER BY name
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var profiles []ProfileInfo
	for rows.Next() {
		var p ProfileInfo
		var createdAtStr, updatedAtStr string
		var desc sql.NullString
		if err := rows.Scan(&p.Name, &desc, &createdAtStr, &updatedAtStr); err != nil {
			return nil, err
		}
		if desc.Valid {
			p.Description = desc.String
		}
		p.CreatedAt, _ = parseStateTime(createdAtStr)
		p.UpdatedAt, _ = parseStateTime(updatedAtStr)
		profiles = append(profiles, p)
	}
	return profiles, rows.Err()
}

func encryptProfile(name string, plaintext []byte) ([]byte, error) {
	key, err := getMasterKey()
	if err != nil {
		return nil, err
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("init cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("init gcm: %w", err)
	}

	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("nonce: %w", err)
	}

	ciphertext := gcm.Seal(nil, nonce, plaintext, []byte(name))
	payload := append([]byte{profileCipherV1}, nonce...)
	payload = append(payload, ciphertext...)
	return payload, nil
}

func decryptProfile(name string, payload []byte) ([]byte, error) {
	if len(payload) < minCipherPayload {
		return nil, errors.New("encrypted profile payload is too short")
	}
	if payload[0] != profileCipherV1 {
		return nil, fmt.Errorf("unsupported profile cipher version: %d", payload[0])
	}

	key, err := getMasterKey()
	if err != nil {
		return nil, err
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("init cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("init gcm: %w", err)
	}

	nonceSize := gcm.NonceSize()
	if len(payload) < 1+nonceSize {
		return nil, errors.New("encrypted profile payload missing nonce")
	}
	nonce := payload[1 : 1+nonceSize]
	ciphertext := payload[1+nonceSize:]

	plaintext, err := gcm.Open(nil, nonce, ciphertext, []byte(name))
	if err != nil {
		return nil, fmt.Errorf("decrypt profile: %w", err)
	}
	return plaintext, nil
}

func getMasterKey() ([]byte, error) {
	// First, try to get master key from secrets file
	cfg, err := secrets.Load()
	if err == nil && cfg.GetMasterKey() != "" {
		key, err := base64.StdEncoding.DecodeString(cfg.GetMasterKey())
		if err != nil {
			return nil, fmt.Errorf("encryption.master_key in secrets file must be base64-encoded: %w", err)
		}
		if len(key) != 32 {
			return nil, fmt.Errorf("encryption.master_key must decode to 32 bytes (got %d)", len(key))
		}
		return key, nil
	}
	if err != nil {
		var notFound *secrets.SecretsNotFoundError
		if !errors.As(err, &notFound) {
			logging.Warn("secrets: failed to load %s for encryption master key; falling back to %s: %v",
				secrets.GetSecretsPath(), masterKeyEnv, err)
		}
	}

	// Fall back to environment variable for backwards compatibility
	raw := os.Getenv(masterKeyEnv)
	if raw == "" {
		return nil, fmt.Errorf("master key not found: set encryption.master_key in %s or %s env var",
			secrets.GetSecretsPath(), masterKeyEnv)
	}
	key, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, fmt.Errorf("%s must be base64-encoded: %w", masterKeyEnv, err)
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("%s must decode to 32 bytes (got %d)", masterKeyEnv, len(key))
	}
	return key, nil
}
