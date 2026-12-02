package j8release

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
)

var oid = regexp.MustCompile("^[0-9a-f]{40}$")
var sha = regexp.MustCompile("^[0-9a-f]{64}$")
var digest = regexp.MustCompile("^sha256:[0-9a-f]{64}$")

type Descriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int64  `json:"size"`
}
type Image struct {
	Name, Digest, Config, Archive string
	Layers                        []string
}

func FileSHA(file string) (string, error) {
	f, err := os.Open(file)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	_, err = io.Copy(h, f)
	return hex.EncodeToString(h.Sum(nil)), err
}

func tarRead(file string, visit func(*tar.Header, io.Reader) error) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()
	reader := tar.NewReader(f)
	for {
		entry, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := visit(entry, reader); err != nil {
			return err
		}
	}
}

func ociMember(file, name string, d Descriptor) ([]byte, error) {
	var content []byte
	err := tarRead(file, func(h *tar.Header, r io.Reader) error {
		if cleanOCIPath(h.Name) != name {
			return nil
		}
		if content != nil || h.Typeflag != tar.TypeReg || h.Size > 8<<20 {
			return errors.New("invalid or duplicate OCI metadata member")
		}
		var err error
		content, err = io.ReadAll(r)
		return err
	})
	if err != nil {
		return nil, err
	}
	if content == nil {
		return nil, fmt.Errorf("missing OCI member %s", name)
	}
	if d.Digest != "" && (int64(len(content)) != d.Size || digestOf(content) != d.Digest) {
		return nil, fmt.Errorf("OCI metadata digest mismatch for %s", name)
	}
	return content, nil
}

func cleanOCIPath(name string) string { return strings.TrimPrefix(name, "./") }
func blob(d Descriptor) string        { return "blobs/sha256/" + strings.TrimPrefix(d.Digest, "sha256:") }
func digestOf(b []byte) string        { return fmt.Sprintf("sha256:%x", sha256.Sum256(b)) }

// InspectOCI verifies the selected manifest and all referenced blobs against the
// actual archive bytes. OCI indexes and BuildKit attestation siblings are excluded.
func InspectOCI(file, role, revision, name string) (Image, error) {
	out := Image{Name: name}
	if !oid.MatchString(revision) || (role != "runtime" && role != "worker") {
		return out, errors.New("invalid OCI candidate inputs")
	}
	var index struct {
		SchemaVersion int
		Manifests     []Descriptor
	}
	data, err := ociMember(file, "index.json", Descriptor{})
	if err != nil || json.Unmarshal(data, &index) != nil || index.SchemaVersion != 2 || len(index.Manifests) != 1 {
		return out, errors.New("expected one OCI manifest in the sealed archive")
	}
	desc := index.Manifests[0]
	if desc.MediaType != "application/vnd.oci.image.manifest.v1+json" || !digest.MatchString(desc.Digest) {
		return out, errors.New("OCI index selected a non-image or invalid digest")
	}
	var manifest struct {
		SchemaVersion int
		Config        Descriptor
		Layers        []Descriptor
	}
	data, err = ociMember(file, blob(desc), desc)
	if err != nil || json.Unmarshal(data, &manifest) != nil || manifest.SchemaVersion != 2 || len(manifest.Layers) == 0 {
		return out, errors.New("invalid OCI manifest")
	}
	if !digest.MatchString(manifest.Config.Digest) || manifest.Config.MediaType != "application/vnd.oci.image.config.v1+json" {
		return out, errors.New("invalid OCI config descriptor")
	}
	var config struct {
		OS, Architecture string
		Config           struct {
			Labels     map[string]string
			Entrypoint []string
			User       string
		}
	}
	data, err = ociMember(file, blob(manifest.Config), manifest.Config)
	if err != nil || json.Unmarshal(data, &config) != nil || config.OS != "linux" || config.Architecture != "amd64" ||
		config.Config.Labels["org.opencontainers.image.revision"] != revision || config.Config.User != "65532:65532" {
		return out, errors.New("wrong OCI source, platform or execution user")
	}
	if role == "runtime" && (!slices.Equal(config.Config.Entrypoint, []string{"/runtime"}) || len(manifest.Layers) != 2) {
		return out, errors.New("image does not match the production runtime target")
	}
	if role == "worker" && !slices.Equal(config.Config.Entrypoint, []string{"python", "-m", "workers"}) {
		return out, errors.New("image does not match the production worker target")
	}
	wanted := map[string]Descriptor{}
	for _, layer := range manifest.Layers {
		if !digest.MatchString(layer.Digest) || layer.Size < 1 || layer.MediaType != "application/vnd.oci.image.layer.v1.tar+gzip" {
			return out, errors.New("invalid or unexpected OCI layer")
		}
		wanted[blob(layer)] = layer
		out.Layers = append(out.Layers, layer.Digest)
	}
	imageFiles := map[string]bool{}
	err = tarRead(file, func(h *tar.Header, r io.Reader) error {
		name := cleanOCIPath(h.Name)
		layer, ok := wanted[name]
		if !ok {
			return nil
		}
		delete(wanted, name)
		sum := sha256.New()
		input := io.TeeReader(r, sum)
		{
			zip, err := gzip.NewReader(input)
			if err != nil {
				return err
			}
			tr := tar.NewReader(zip)
			for {
				member, err := tr.Next()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return err
				}
				if member.Typeflag == tar.TypeDir {
					continue
				}
				n := path.Clean(member.Name)
				if role == "worker" {
					if member.Typeflag == tar.TypeReg && (n == "app/python/workers/__main__.py" ||
						n == "app/requirements-worker.txt" || n == "var/lib/dpkg/status") {
						imageFiles[n] = true
					}
					continue
				}
				if imageFiles[n] || member.Typeflag != tar.TypeReg || (n != "runtime" && n != "etc/ssl/certs/ca-certificates.crt") {
					return fmt.Errorf("unexpected runtime image file %s", n)
				}
				imageFiles[n] = true
				if n == "runtime" {
					b, err := io.ReadAll(io.LimitReader(tr, 64<<20))
					if err != nil || int64(len(b)) != member.Size {
						return errors.New("read release runtime for build settings")
					}
					settings, err := buildinfo.Read(bytes.NewReader(b))
					if err != nil {
						return err
					}
					if settings.Path != "durable-agent-execution-engine/cmd/runtime" || settings.GoVersion != "go1.27.4" {
						return errors.New("unexpected runtime executable or Go toolchain")
					}
					for _, s := range settings.Settings {
						if (s.Key == "-tags" && s.Value != "") || (s.Key == "CGO_ENABLED" && s.Value != "0") {
							return errors.New("runtime uses non-release compilation settings")
						}
					}
				}
			}
			if _, err := io.Copy(io.Discard, zip); err != nil {
				return err
			}
			if err := zip.Close(); err != nil {
				return err
			}
		}
		if _, err := io.Copy(io.Discard, input); err != nil {
			return err
		}
		if h.Size != layer.Size || "sha256:"+hex.EncodeToString(sum.Sum(nil)) != layer.Digest {
			return errors.New("OCI layer digest mismatch")
		}
		return nil
	})
	if err != nil {
		return out, err
	}
	expectedFiles := 2
	if role == "worker" {
		expectedFiles = 3
	}
	if len(wanted) != 0 || len(imageFiles) != expectedFiles {
		return out, errors.New("incomplete image inventory")
	}
	out.Digest, out.Config = desc.Digest, manifest.Config.Digest
	out.Archive, err = FileSHA(file)
	return out, err
}

type DBIdentity struct {
	Built                    time.Time
	Schema, Checksum, Source string
}

func (db DBIdentity) Validate(now time.Time) error {
	if db.Built.IsZero() || now.Before(db.Built) || now.Sub(db.Built) > 72*time.Hour ||
		!strings.HasPrefix(db.Schema, "6.") || !sha.MatchString(db.Checksum) ||
		db.Source != "https://grype.anchore.io/databases" {
		return errors.New("missing, stale or unbound Grype database")
	}
	return nil
}

type Finding struct {
	Advisory, Namespace, Package, Version, Severity, FixState string
	FixedVersions                                             []string
}

type Match struct {
	Vulnerability struct {
		ID, Namespace, Severity string
		Fix                     struct {
			State    string
			Versions []string
		}
	}
	Artifact struct {
		Name, Version, Type, PURL string
		Upstreams                 []struct{ Name, Version string }
	}
	MatchDetails           []struct{ Type string }
	RelatedVulnerabilities []struct{ ID string }
}

type GrypeReport struct {
	Matches        []json.RawMessage
	IgnoredMatches []json.RawMessage
	Source         *struct {
		Type   string
		Target json.RawMessage
	}
	Descriptor struct {
		Name, Version string
		DB            json.RawMessage
	}
	AlertsByPackage []json.RawMessage
}

type RawMatch struct {
	Role  string
	Index *int
	Hash  string
}

type Occurrence struct {
	RawMatch
	Finding
	Type, Name, Source, SourceVersion string
	RelatedAdvisories                 []string
	Disputed                          bool
}

var pythonNameSeparator = regexp.MustCompile("[-_.]+")
var debianBinarySuffix = regexp.MustCompile(`\+b[0-9]+$`)

func (r GrypeReport) Occurrences(role string) ([]Occurrence, error) {
	if !slices.Contains(imageRoles, role) {
		return nil, errors.New("invalid Grype image role")
	}
	if r.Descriptor.Name != "grype" || r.Descriptor.Version != "0.122.0" || r.Matches == nil ||
		len(r.IgnoredMatches) != 0 || r.Source == nil || len(r.Descriptor.DB) == 0 || string(r.Descriptor.DB) == "null" {
		return nil, errors.New("incomplete or filtered Grype report")
	}
	result := make([]Occurrence, 0, len(r.Matches))
	for index, raw := range r.Matches {
		var m Match
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, errors.New("invalid raw Grype match")
		}
		var value map[string]any
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if err := decoder.Decode(&value); err != nil {
			return nil, errors.New("cannot canonicalize raw Grype match")
		}
		canonical, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		v, p := m.Vulnerability, m.Artifact
		pkg := p.PURL
		if pkg == "" {
			pkg = p.Type + ":" + p.Name
		}
		if v.ID == "" || v.Namespace == "" || p.Name == "" || p.Version == "" || p.Type == "" || v.Fix.State == "" {
			return nil, errors.New("unidentified Grype match")
		}
		o := Occurrence{
			RawMatch: RawMatch{role, &index, checksum(canonical)},
			Finding:  Finding{v.ID, v.Namespace, pkg, p.Version, v.Severity, v.Fix.State, v.Fix.Versions},
			Type:     p.Type, Name: p.Name, Source: p.Name, SourceVersion: p.Version,
			Disputed: p.Type == "binary",
		}
		if p.Type == "deb" && len(p.Upstreams) == 1 {
			o.Source = p.Upstreams[0].Name
			if p.Upstreams[0].Version != "" {
				o.SourceVersion = p.Upstreams[0].Version
			}
		}
		if p.Type == "deb" {
			o.SourceVersion = debianBinarySuffix.ReplaceAllString(o.SourceVersion, "")
			o.Disputed = len(p.Upstreams) > 1 || !strings.HasPrefix(v.Namespace, "debian:distro:debian:13")
		}
		if p.Type == "python" {
			o.Source = pythonNameSeparator.ReplaceAllString(strings.ToLower(p.Name), "-")
		}
		for _, detail := range m.MatchDetails {
			o.Disputed = o.Disputed || detail.Type == "cpe-match"
		}
		for _, related := range m.RelatedVulnerabilities {
			o.RelatedAdvisories = append(o.RelatedAdvisories, related.ID)
		}
		result = append(result, o)
	}
	return result, nil
}

func checksum(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

type Statement struct {
	Type      string `json:"_type"`
	Predicate string `json:"predicateType"`
	Subject   []struct {
		Name   string
		Digest map[string]string
	}
	Body json.RawMessage `json:"predicate"`
}

var ErrSubject = errors.New("provenance subject digest mismatch")

// VerifySubject checks the already-verified statement against the actual image.
// Signature and trusted-builder verification belong to gh attestation verify.
func VerifySubject(statement Statement, name, actual string) error {
	return verifySubject(statement, "https://slsa.dev/provenance/v1", name, actual)
}

func verifySubject(statement Statement, predicateType, name, actual string) error {
	if statement.Type != "https://in-toto.io/Statement/v1" || statement.Predicate != predicateType ||
		len(statement.Subject) != 1 || !digest.MatchString(actual) {
		return errors.New("invalid provenance statement")
	}
	subject := statement.Subject[0]
	if subject.Name != name || "sha256:"+subject.Digest["sha256"] != actual {
		return ErrSubject
	}
	return nil
}
