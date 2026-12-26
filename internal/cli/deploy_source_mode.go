package cli

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/spf13/cobra"

	"github.com/dexadata/dexaflow/internal/connectors"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/sourcecheck"
	"github.com/dexadata/dexaflow/internal/sourcepkg"
)

// A deploy in source mode (#1772, ADR 0067) registers a DAG's dag.py as the
// version's source on the operator's runtime image: nothing is built or
// pushed, and no registry is needed. It applies when a target, the workspace
// defaults or the cluster's deploy defaults name the runtime image
// (source_mode_image), and only to a DAG that dag.py alone describes: one
// that needs a build is refused, with the reason, before any network call
// when the setting is local.

// sourceModeNone is the source_mode_image that clears the one a less
// specific layer, or the cluster, sets: the deploy builds.
const sourceModeNone = "none"

// noSourceModeFlag is the deploy and status flag that turns source mode off
// for one command, whatever sets source_mode_image.
const noSourceModeFlag = "no-source-mode"

// sourceModeChoice is the runtime image of a source mode deploy and where it
// came from; the zero value is a deploy that builds.
type sourceModeChoice struct {
	image  string
	source string
	// cleared is a layer's source_mode_image: none (pickSourceMode).
	cleared bool
}

// on reports whether the deploy runs in source mode.
func (s sourceModeChoice) on() bool {
	return s.image != ""
}

// localSourceMode is the source mode choice of the local layers alone, a
// target and the workspace defaults, read before the server is asked
// anything. It is the zero value when they name no runtime image or when the
// target cannot be resolved (the deploy reports that itself).
func localSourceMode(cmd *cobra.Command, dir string) sourceModeChoice {
	layers, err := defaultsLayers(cmd, dir, true)
	if err != nil {
		return sourceModeChoice{}
	}
	choice, _ := resolveSourceMode(cmd, layers, nil, "") //nolint:errcheck // with no cluster there is nothing to disagree with.
	return choice
}

// resolveSourceMode settles the runtime image of a deploy from the local
// layers (a target, then the workspace defaults), the cluster's deploy
// defaults (nil when none) and registrySource, where the registry url came
// from.
//
// --no-source-mode, or a local source_mode_image: none, turns source mode
// off. A local image wins, but one that differs from the image the cluster
// advertises is refused, naming both: the server runs a source mode version
// only on its own runtime image, so the deploy could never run. The
// cluster's image applies alone only when no local source chose a registry
// (#1704): a person who set one meant a build.
func resolveSourceMode(cmd *cobra.Command, local []defaultsLayer, cluster *defaultsLayer, registrySource string) (sourceModeChoice, error) {
	if off, _ := cmd.Flags().GetBool(noSourceModeFlag); off { //nolint:errcheck // only deploy and status have the flag.
		return sourceModeChoice{}, nil
	}
	choice := pickSourceMode(local)
	if choice.cleared {
		return sourceModeChoice{}, nil
	}
	var offer sourceModeChoice
	if cluster != nil {
		offer = pickSourceMode([]defaultsLayer{*cluster})
	}
	switch {
	case choice.on() && offer.on() && offer.image != choice.image:
		return sourceModeChoice{}, fmt.Errorf("source_mode_image %q (from %s) is not the runtime image %q of %s; "+
			"the server runs source mode only on its own execution.source_mode.image: set that image, "+
			"or source_mode_image: none (or --no-source-mode) to build",
			printable(choice.image), choice.source, printable(offer.image), offer.source)
	case choice.on():
		return choice, nil
	case offer.on() && (registrySource == "" || registrySource == cluster.name):
		return offer, nil
	}
	return sourceModeChoice{}, nil
}

// check refuses a source mode deploy that cannot work: a runtime image not
// pinned by a full digest, which no server runs in source mode, or a DAG
// that needs a build (needs, from scanSourceMode).
func (s sourceModeChoice) check(dir string, needs []string) error {
	if !s.on() {
		return nil
	}
	if err := checkSourceModeImage(s.image); err != nil {
		return fmt.Errorf("source_mode_image %q (from %s) %v; "+
			"source mode runs only the server's execution.source_mode.image: copy it byte for byte", printable(s.image), s.source, err)
	}
	if len(needs) == 0 {
		return nil
	}
	return fmt.Errorf("source mode (source_mode_image from %s) registers dag.py alone on the runtime image, with no build, "+
		"but %s needs a build:\n  - %s\n"+
		"  Remove what needs the build, or deploy to a target without source_mode_image to build an image",
		s.source, dir, strings.Join(needs, "\n  - "))
}

// checkFlags refuses --dockerfile in source mode, which builds nothing, and,
// when notify is set (not on a watch's redeploys), notes on stderr each build
// flag it ignores (--registry, --platform, --rebuild, --builder) and warns
// about the files a build would have copied (scan.extras).
func (s sourceModeChoice) checkFlags(cmd *cobra.Command, scan sourceModeScan, notify bool) error {
	if !s.on() {
		return nil
	}
	if cmd.Flags().Changed("dockerfile") {
		return fmt.Errorf("--dockerfile names a Dockerfile to build, but source mode (source_mode_image from %s) builds nothing: "+
			"drop --dockerfile, or pass --no-source-mode to build", s.source)
	}
	if !notify {
		return nil
	}
	warn := cmd.ErrOrStderr()
	for _, f := range []string{"registry", platformFlag, "rebuild", "builder"} {
		if cmd.Flags().Changed(f) {
			//nolint:errcheck // a note that cannot be delivered must not fail the deploy
			fmt.Fprintf(warn, "note: --%s changes nothing in source mode (source_mode_image from %s): nothing is built or pushed\n", f, s.source)
		}
	}
	if w := scan.warning(scan.source); w != "" {
		io.WriteString(warn, w) //nolint:errcheck,gosec // a warning that cannot be delivered must not fail the deploy
	}
	return nil
}

// checkSourceModeImage refuses a runtime image no server runs in source
// mode: one not pinned by a full digest, or not an image reference at all
// (domain.CheckImageReference, then the reference grammar, strictly).
func checkSourceModeImage(image string) error {
	if !domain.IsDigestPinned(image) {
		return errors.New("is not pinned by a full digest (image@sha256:<64 hex>)")
	}
	if domain.CheckImageReference("source_mode_image", image) != nil {
		return errors.New("is not an image reference: it holds whitespace, a control character or a character no reference can")
	}
	ref, err := name.ParseReference(image, name.StrictValidation)
	if err != nil {
		return fmt.Errorf("is not an image reference (%s)", printable(err.Error()))
	}
	if _, ok := ref.(name.Digest); !ok {
		return errors.New("is not an image reference pinned by a digest")
	}
	return nil
}

// sourceModeScan is what source mode makes of a project: needs, what needs
// an image build, which source mode refuses; extras, the other files a build
// would have copied into the image, which the task will not see, and which
// it only warns about.
type sourceModeScan struct {
	needs []string
	// includes are the include_paths entries besides the DAG source, slash
	// paths: a need on a server that does not run source packages, the
	// package's contents on one that does (ADR 0125).
	includes []string
	// moduleFiles and modulePkgs are the local Python modules (top-level
	// .py files) and packages (directories, with their slash) beside the DAG
	// source, a need unless a source package carries them.
	moduleFiles, modulePkgs []string
	// packable says the project may travel as a source package: its DAG
	// source sits at the project root, where the package keeps it, and its
	// include_paths read.
	packable bool
	// connectors are the project's connectors, a build need unless the
	// runtime image already carries their providers (needsOn).
	connectors []string
	extras     []string
	// source is the DAG source's project-relative path, for the warning.
	source string
	// packagedWarning words the warning for a deploy that sends a source
	// package of the include_paths (ADR 0125).
	packagedWarning bool
}

// scanSourceMode scans the project at dir for a source mode deploy:
// packages to install, build steps, and the files the task would need
// besides the DAG source. cfg is the project's own config, read before any
// default fills it in.
func scanSourceMode(dir string, cfg *domain.DexaflowConfig) sourceModeScan {
	needs := configNeeds(cfg)
	needs = append(needs, fileNeeds(dir)...)
	source := filepath.ToSlash(filepath.Clean(cfg.DagSource))
	scan := sourceModeScan{connectors: cfg.Connectors, source: source, packable: !strings.Contains(source, "/")}
	includes, ierr := extraIncludePaths(cfg, map[string]bool{filepath.Clean(cfg.DagSource): true})
	switch {
	case ierr != nil:
		needs = append(needs, fmt.Sprintf("include_paths in dexaflow.yaml (%v)", ierr))
		scan.packable = false
	case len(includes) > 0:
		for _, inc := range includes {
			scan.includes = append(scan.includes, filepath.ToSlash(inc))
		}
	}
	files, err := projectFiles(dir, cfg)
	if err != nil {
		needs = append(needs, fmt.Sprintf("the project's files (%v)", err))
		scan.needs = needs
		scan.packable = false
		return scan
	}
	scan.needs = needs
	scan.moduleFiles, scan.modulePkgs, scan.extras = classifyProjectFiles(dir, cfg, files)
	return scan
}

// needsOn is what makes the project need a build on the runtime image
// image, its include_paths and local modules included: a source-mode deploy
// that carries dag.py alone.
func (s sourceModeScan) needsOn(image string) []string {
	needs := s.buildNeedsOn(image)
	if len(s.includes) > 0 {
		needs = append(needs, fmt.Sprintf("include_paths in dexaflow.yaml (%s, files to copy into the image)", strings.Join(s.includes, ", ")))
	}
	return append(needs, moduleNeeds(s.moduleFiles, s.modulePkgs, "only dag.py reaches the task unless the server runs source packages")...)
}

// needsWith is needsOn for a deploy to a server that runs source packages
// when packages is set (ADR 0125): a packable project's include_paths then
// travel in the package and need no build, and so do the local modules
// they cover. A local module they leave out is still a need, named with the
// fix: a build would leave it out of the image too.
func (s sourceModeScan) needsWith(image string, packages bool) []string {
	if !packages || !s.packable {
		return s.needsOn(image)
	}
	var mods, pkgs []string
	for _, f := range s.moduleFiles {
		if !s.covered(f) {
			mods = append(mods, f)
		}
	}
	for _, p := range s.modulePkgs {
		if !s.covered(strings.TrimSuffix(p, "/")) {
			pkgs = append(pkgs, p)
		}
	}
	return append(s.buildNeedsOn(image), moduleNeeds(mods, pkgs, "add it to include_paths to send it in the source package")...)
}

// packaged reports whether a source-mode deploy to a server that runs
// packages (packages) sends the project as one: it is packable and its
// include_paths name files besides the DAG source.
func (s sourceModeScan) packaged(packages bool) bool {
	return packages && s.packable && len(s.includes) > 0
}

// covered reports whether the project path p is an include_paths entry or
// under one.
func (s sourceModeScan) covered(p string) bool {
	for _, inc := range s.includes {
		if p == inc || strings.HasPrefix(p, inc+"/") {
			return true
		}
	}
	return false
}

// moduleNeeds words the local modules (top-level .py files) and Python
// packages (directories, with their slash) as needs, why saying what to
// make of them.
func moduleNeeds(mods, pkgs []string, why string) []string {
	var needs []string
	if len(mods) > 0 {
		needs = append(needs, fmt.Sprintf("%s beside the DAG source (%s)", strings.Join(mods, ", "), why))
	}
	if len(pkgs) > 0 {
		needs = append(needs, fmt.Sprintf("%s (Python packages; %s)", strings.Join(pkgs, ", "), why))
	}
	return needs
}

// buildNeedsOn is what makes the project need a build on the runtime image
// image, its local modules aside: the needs scanned, and its connectors
// unless image is the data runtime image and installs every one of their
// providers (#2628). That image ships them so a DAG of provider operators
// runs without a build, and the connectors line stays, since compile checks
// each operator's provider against it.
func (s sourceModeScan) buildNeedsOn(image string) []string {
	if len(s.connectors) == 0 {
		return s.needs
	}
	if !connectors.IsDataRuntimeImage(image) {
		return append([]string{"connectors in dexaflow.yaml (provider packages to install)"}, s.needs...)
	}
	missing := connectors.NotOnDataRuntime(s.connectors)
	if len(missing) == 0 {
		return s.needs
	}
	return append([]string{fmt.Sprintf("connectors in dexaflow.yaml (%s: not on the data runtime image)",
		strings.Join(missing, ", "))}, s.needs...)
}

// warning words the extras of a source mode deploy of the DAG source
// named source, "" when there are none.
func (s sourceModeScan) warning(source string) string {
	if len(s.extras) == 0 {
		return ""
	}
	shown, more := s.extras, ""
	if len(shown) > maxExtrasShown {
		shown, more = shown[:maxExtrasShown], fmt.Sprintf(" and %d more", len(s.extras)-maxExtrasShown)
	}
	if s.packagedWarning {
		return fmt.Sprintf("warning: the source package carries %s and include_paths (%s); the task will not see %s%s "+
			"(add them to include_paths to send them, or to exclude_paths to silence this)\n", source, strings.Join(s.includes, ", "), strings.Join(shown, ", "), more)
	}
	return fmt.Sprintf("warning: source mode registers %s alone; a build would also have copied %s%s, "+
		"which the task will not see (add them to exclude_paths to silence this)\n", source, strings.Join(shown, ", "), more)
}

// maxExtrasShown caps the files the source mode warning names.
const maxExtrasShown = 10

// configNeeds lists the dexaflow.yaml keys that need an image build.
func configNeeds(cfg *domain.DexaflowConfig) []string {
	var needs []string
	keys := []struct {
		set  bool
		what string
	}{
		{len(cfg.Dependencies) > 0, "dependencies in dexaflow.yaml (packages to install)"},
		{len(cfg.SystemPackages) > 0, "system_packages in dexaflow.yaml (packages to install)"},
		{cfg.BaseImage != "", "base_image in dexaflow.yaml (the image to build on)"},
		{cfg.Build != nil && cfg.Build.Dockerfile != "", "build.dockerfile in dexaflow.yaml (a Dockerfile to build)"},
		{cfg.Build != nil && cfg.Build.Context != "" && filepath.Clean(cfg.Build.Context) != ".", "build.context in dexaflow.yaml (a build context to copy from)"},
		{cfg.Dbt != nil || len(cfg.DbtGroups) > 0, "a dbt project (dbt or dbt_groups in dexaflow.yaml)"},
	}
	for _, k := range keys {
		if k.set {
			needs = append(needs, k.what)
		}
	}
	return needs
}

// fileNeeds lists the build files at the top of the project: a
// requirements.txt and a Dockerfile.
func fileNeeds(dir string) []string {
	var needs []string
	for _, f := range []struct{ name, why string }{
		{"requirements.txt", "packages to install"},
		{"Dockerfile", "a Dockerfile to build"},
	} {
		if fileExists(filepath.Join(dir, f.name)) {
			needs = append(needs, fmt.Sprintf("%s (%s)", f.name, f.why))
		}
	}
	return needs
}

// projectFiles lists, as sorted slash paths relative to dir, the files of
// the project the label walker keeps (exclude_paths, the .dockerignore and
// its other skip rules honored), without reading them.
func projectFiles(dir string, cfg *domain.DexaflowConfig) ([]string, error) {
	w, err := newContentWalker(dir, cfg, deployOutput(dir), false, sha256.New())
	if err != nil {
		return nil, err
	}
	var files []string
	w.list = true
	w.seen = func(file string) {
		if rel, rerr := filepath.Rel(w.realDir, file); rerr == nil {
			files = append(files, filepath.ToSlash(rel))
		}
	}
	if werr := w.hashRoot(hashRootSpec{name: ".", inside: true}); werr != nil {
		return nil, werr
	}
	sort.Strings(files)
	return files, nil
}

// classifyProjectFiles splits files (projectFiles) into the Python code a
// task could import, which only an image or a source package would carry
// (mods, other top-level modules, and pkgs, the packages as directories with
// their slash), and the other files a build would have copied (extras). The DAG source, the project's config, the
// build files fileNeeds names, Python test files and an empty top-level
// __init__.py are neither.
func classifyProjectFiles(dir string, cfg *domain.DexaflowConfig, files []string) (mods, pkgs, extras []string) {
	source := filepath.ToSlash(filepath.Clean(cfg.DagSource))
	seenPkg := map[string]bool{}
	for _, f := range files {
		top, isPy := !strings.Contains(f, "/"), strings.HasSuffix(f, ".py")
		switch {
		case f == source, top && sourceModeKnownFiles[f]:
		case isPy && pythonTestFile(path.Base(f)):
		case f == "__init__.py" && emptyFile(filepath.Join(dir, f)):
		case isPy && top:
			mods = append(mods, f)
		case isPy:
			dirName, _, _ := strings.Cut(f, "/")
			if pkg := dirName + "/"; !seenPkg[pkg] {
				seenPkg[pkg] = true
				pkgs = append(pkgs, pkg)
			}
		default:
			extras = append(extras, f)
		}
	}
	return mods, pkgs, extras
}

// sourceModeKnownFiles are the top-level files source mode accounts for
// itself: the project's config, and the build files fileNeeds refuses.
var sourceModeKnownFiles = map[string]bool{
	projectConfigFile: true, legacyProjectConfigFile: true,
	"requirements.txt": true, "Dockerfile": true,
	".gitignore": true, ".gitattributes": true,
}

// pythonTestFile reports whether base names a pytest file: test_*.py,
// *_test.py or conftest.py, which the task never imports.
func pythonTestFile(base string) bool {
	return base == "conftest.py" || strings.HasPrefix(base, "test_") || strings.HasSuffix(base, "_test.py")
}

// emptyFile reports whether file is a file with nothing in it but
// whitespace.
func emptyFile(file string) bool {
	data, err := os.ReadFile(file) //nolint:gosec // a file of the project being deployed
	return err == nil && strings.TrimSpace(string(data)) == ""
}

// checkSourceModeSpec refuses the compiled dag.json at output when the
// server would: in source mode its source must be present and at most
// domain.MaxSourceModeBytes (domain.CheckSourceMode, the check the register
// makes), on exactly the runtime image, and with packaged its source package
// must pass the register's checks too (sourcecheck.CheckSpec, ADR 0125).
func checkSourceModeSpec(output, image string, packaged bool) error {
	data, err := os.ReadFile(output) //nolint:gosec // the compiled dag.json of the DAG directory
	if err != nil {
		return fmt.Errorf("reading %s: %w", output, err)
	}
	var spec domain.DAGSpec
	if jerr := json.Unmarshal(data, &spec); jerr != nil {
		return fmt.Errorf("parsing %s: %w", output, jerr)
	}
	if spec.Image != image {
		return fmt.Errorf("source mode: %s names image %q, not the runtime image %q", output, spec.Image, image)
	}
	if cerr := domain.CheckSourceMode(image, &spec); cerr != nil {
		return fmt.Errorf("%w (dexaflow deploy compiled %s)", cerr, output)
	}
	if cerr := sourcecheck.CheckSpec(&spec, image, packaged); cerr != nil {
		return fmt.Errorf("%w (dexaflow deploy compiled %s)", cerr, output)
	}
	return nil
}

// embedSourcePackage puts the source package of the project at dir into the
// compiled dag.json at output (ADR 0125): the files a generated Dockerfile
// would copy, walked as the version label walks them (the DAG source and the
// include_paths entries, exclude_paths and the .dockerignore applied), at
// their paths in the project, the DAG source as the entry. Nothing the
// project does not name goes in, and the label hashes all of it, so a new
// package is always a new version. A symbolic link is refused rather than
// followed. A package over domain.MaxSourceModeBytes encoded is refused with
// the size, before anything is sent.
func embedSourcePackage(output, dir string, cfg *domain.DexaflowConfig) error {
	files, err := sourcePackageFiles(dir, cfg, output)
	if err != nil {
		return err
	}
	data, err := sourcepkg.Build(files)
	if err != nil {
		return err
	}
	pkg := sourcecheck.Encode(filepath.ToSlash(filepath.Clean(cfg.DagSource)), data)
	if n := len(pkg.Data); n > domain.MaxSourceModeBytes {
		return fmt.Errorf("source mode: the source package of %s is %d bytes encoded (%d files), over the %d byte limit; "+
			"add what the task does not need to exclude_paths, or deploy with --no-source-mode to build an image", dir, n, len(files), domain.MaxSourceModeBytes)
	}
	raw, err := os.ReadFile(output) //nolint:gosec // the compiled dag.json of the DAG directory
	if err != nil {
		return fmt.Errorf("reading %s: %w", output, err)
	}
	var spec domain.DAGSpec
	if jerr := json.Unmarshal(raw, &spec); jerr != nil {
		return fmt.Errorf("parsing %s: %w", output, jerr)
	}
	spec.SourcePackage = pkg
	out, err := json.MarshalIndent(&spec, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding %s: %w", output, err)
	}
	if werr := os.WriteFile(output, append(out, '\n'), 0o600); werr != nil {
		return fmt.Errorf("writing %s: %w", output, werr)
	}
	return nil
}

// sourcePackageFiles reads the files embedSourcePackage packs, refusing a
// symbolic link anywhere on a file's path inside the project.
func sourcePackageFiles(dir string, cfg *domain.DexaflowConfig, output string) ([]sourcepkg.File, error) {
	root, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, fmt.Errorf("resolving %s: %w", dir, err)
	}
	w, err := newContentWalker(root, cfg, output, false, sha256.New())
	if err != nil {
		return nil, fmt.Errorf("listing the files of the source package: %w", err)
	}
	// The roots a build copies: the DAG source and the include_paths, or
	// the whole project when an entry is ".". Bash scripts the label also
	// hashes travel in dag.json, not in the package.
	copies := map[string]bool{filepath.Clean(cfg.DagSource): true, ".": true}
	for _, r := range copiedRoots(cfg) {
		copies[filepath.Clean(r)] = true
	}
	var names []string
	w.list = true
	w.named = func(slash string) { names = append(names, slash) }
	for _, spec := range w.roots("") {
		if spec.pinned || !copies[filepath.Clean(spec.name)] {
			continue
		}
		if lerr := refuseLinkOnPath(root, filepath.ToSlash(spec.name)); lerr != nil && !errors.Is(lerr, fs.ErrNotExist) {
			return nil, lerr
		}
		if werr := w.hashRoot(spec); werr != nil {
			return nil, fmt.Errorf("listing the files of the source package: %w", werr)
		}
	}
	sort.Strings(names)
	names = slices.Compact(names)
	files := make([]sourcepkg.File, 0, len(names))
	for _, file := range names {
		if lerr := refuseLinkOnPath(root, file); lerr != nil {
			return nil, lerr
		}
		if secretishPath(file) && !cfg.BakedFileAllowed(file) {
			return nil, fmt.Errorf("source mode: %s looks like a credential, and a source package is stored with the version, "+
				"where whoever can read the DAG's code can read it; add it to exclude_paths, or to allow_baked_files to send it on purpose", file)
		}
		data, rerr := os.ReadFile(filepath.Join(root, filepath.FromSlash(file))) //nolint:gosec // a file of the project being deployed
		if rerr != nil {
			return nil, fmt.Errorf("reading %s: %w", file, rerr)
		}
		files = append(files, sourcepkg.File{Path: file, Data: data})
	}
	return files, nil
}

// secretishPath reports whether the project path file (a slash path) is a
// file or sits in a directory whose name is nearly always a credential
// (secretishNames, secretishDirs, .env.*).
func secretishPath(file string) bool {
	parts := strings.Split(file, "/")
	base := parts[len(parts)-1]
	if strings.HasPrefix(base, ".env.") || slices.Contains(secretishNames, base) {
		return true
	}
	for _, dir := range parts[:len(parts)-1] {
		if slices.Contains(secretishDirs, dir) {
			return true
		}
	}
	return false
}

// refuseLinkOnPath refuses the project path file (a slash path under root)
// when it, or a directory on the way to it, is a symbolic link: a package
// holds regular files only, and following the link could pack a file from
// outside the project.
func refuseLinkOnPath(root, file string) error {
	at := root
	for _, part := range strings.Split(file, "/") {
		at = filepath.Join(at, part)
		info, err := os.Lstat(at)
		if err != nil {
			return fmt.Errorf("reading %s: %w", file, err)
		}
		if part == "." {
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("source mode: %s is a symbolic link, which a source package cannot carry; "+
				"replace it with the file, or deploy with --no-source-mode to build an image", file)
		}
	}
	return nil
}

// checkSourceModeScan refuses a source mode deploy of the project at dir
// that cannot work on the cluster (its deploy defaults, nil for none), and
// reports whether it sends the project as a source package (ADR 0125): the
// cluster runs packages and the project's include_paths name files besides
// its DAG source. A packaged deploy carries its include_paths, so scan's
// extras keep only the files they leave out, which the warning names.
func checkSourceModeScan(dir string, choice sourceModeChoice, scan *sourceModeScan, cluster *defaultsLayer) (bool, error) {
	packages := cluster != nil && cluster.sourceModePackages
	if err := choice.check(dir, scan.needsWith(choice.image, packages)); err != nil {
		return false, err
	}
	packaged := choice.on() && scan.packaged(packages)
	if packaged {
		var left []string
		for _, f := range scan.extras {
			if !scan.covered(f) {
				left = append(left, f)
			}
		}
		scan.extras = left
		scan.packagedWarning = true
	}
	return packaged, nil
}
