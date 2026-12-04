# Catalog sanity check for one Syft JSON SBOM. Emits at most ten specific
# failure reasons and nothing on success. Inputs: --arg role runtime|worker and
# --argjson pins, the hash-locked worker requirements as [{name, version}] with
# PEP 503 normalized names. This is not the vulnerability scan policy.
def pep503: ascii_downcase | gsub("[-_.]+"; "-");
(.artifacts // []) as $a |
[
  (if .descriptor.name != "syft" or .descriptor.version != "1.57.2"
   then "unexpected SBOM generator \(.descriptor.name) \(.descriptor.version)" else empty end),
  (if $role == "runtime" then
     (if any($a[]; .type == "go-module") | not then "no go-module packages" else empty end),
     (if any($a[]; .name == "stdlib" or .name == "go" or .name == "golang") | not
      then "no Go standard library package" else empty end)
   elif $role == "worker" then
     (if any($a[]; .type == "deb") | not then "no deb packages" else empty end),
     (if ($pins | length) == 0 then "no hash-locked worker requirements" else empty end),
     ($pins[] | . as $p
      | select(any($a[]; .type == "python" and (.name | pep503) == $p.name and .version == $p.version) | not)
      | "missing hash-locked python package \($p.name)==\($p.version)")
   else "unknown image role \($role)" end)
] | .[:10][]
