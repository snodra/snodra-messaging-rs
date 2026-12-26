//! The repository README and every crate README follow the shared layout of the Snodra libraries,
//! link only public pages, and install the release this tree is. Their Rust blocks run as doctests
//! (each crate's `ReadmeDoctests`), which this test checks are wired.

use std::fs;
use std::path::{Path, PathBuf};

const REPOSITORY: &str = "https://github.com/snodra/snodra-messaging-rs";
const MASCOT: &str = "https://raw.githubusercontent.com/snodra/snodra-messaging-rs/main/docs/assets/brand/svg/snodra-messaging.svg";
const CORE: &str = "snodra-messaging";
const MACROS: &str = "snodra-messaging-macros";
const CONTRIBUTING: &str =
    "Branches off `main`, conventional commits, a pull request with a green workflow.";
const COPYRIGHT: &str = "© 2026 Guilherme D'Amoreira.";
const README_DOCTESTS: &str = "#[doc = include_str!(\"../README.md\")]";

const REPOSITORY_SECTIONS: [&str; 11] = [
    "What it is",
    "Install",
    "Add-ons",
    "A message type",
    "A handler",
    "An event",
    "Hub notices",
    "Documentation",
    "Contributing",
    "Releases",
    "License",
];
const CRATE_SECTIONS: [&str; 7] = [
    "What it is",
    "Install",
    "Usage",
    "Documentation",
    "Contributing",
    "Releases",
    "License",
];
const ALLOWED_PREFIXES: [&str; 6] = [
    "https://snodra.damoreira.com/",
    "https://github.com/snodra/",
    "https://raw.githubusercontent.com/snodra/",
    "https://img.shields.io/",
    "https://crates.io/",
    "https://docs.rs/",
];

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The package name of a manifest: `name = "…"` under `[package]`.
fn package_name(manifest: &str) -> Option<String> {
    let mut in_package = false;
    for line in manifest.lines() {
        if line.starts_with('[') {
            in_package = line.trim() == "[package]";
        } else if in_package && let Some(rest) = line.strip_prefix("name = \"") {
            return rest.strip_suffix('"').map(str::to_string);
        }
    }
    None
}

/// The crates under `crates/`: (directory, package name), by name.
fn crates() -> Vec<(PathBuf, String)> {
    let mut out: Vec<(PathBuf, String)> = fs::read_dir(root().join("crates"))
        .expect("crates/")
        .map(|entry| entry.expect("an entry of crates/").path())
        .filter(|dir| dir.join("Cargo.toml").is_file())
        .map(|dir| {
            let name = package_name(&read(&dir.join("Cargo.toml")))
                .unwrap_or_else(|| panic!("{}: no package name", dir.display()));
            (dir, name)
        })
        .collect();
    out.sort_by(|a, b| a.1.cmp(&b.1));
    assert!(out.len() >= 5, "only {} crates under crates/", out.len());
    out
}

/// The repository README, then every crate README.
fn readmes() -> Vec<PathBuf> {
    let mut paths = vec![root().join("README.md")];
    paths.extend(crates().into_iter().map(|(dir, _)| dir.join("README.md")));
    paths
}

/// The text outside the fenced code blocks.
fn prose(text: &str) -> String {
    let mut out = String::new();
    let mut fenced = false;
    for line in text.lines() {
        if line.trim_start().starts_with("```") {
            fenced = !fenced;
            continue;
        }
        if !fenced {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

/// The `##` headings, in order.
fn sections(text: &str) -> Vec<String> {
    prose(text)
        .lines()
        .filter_map(|l| l.strip_prefix("## "))
        .map(str::to_string)
        .collect()
}

/// The body of the `##` section `name`, trimmed.
fn section(text: &str, name: &str) -> String {
    let Some((_, after)) = text.split_once(&format!("\n## {name}\n")) else {
        return String::new();
    };
    let body = after.split_once("\n## ").map_or(after, |(body, _)| body);
    body.trim().to_string()
}

/// Checks that `text` opens with the shared header block; returns its badge lines.
fn header(path: &Path, text: &str, mascot: &str, width: u32, title: &str) -> Vec<String> {
    let lines: Vec<&str> = text.lines().collect();
    let at = |i: usize| lines.get(i).copied().unwrap_or("<end of file>");
    let fail = |i: usize, want: &str| -> ! {
        panic!(
            "{} does not open with the shared header block: line {} is {:?}, want {want}",
            path.display(),
            i + 1,
            at(i)
        )
    };
    let image = format!(
        "  <img alt=\"Snodra Messaging for Rust mascot\" src=\"{mascot}\" width=\"{width}\">"
    );
    let heading = format!("<h1 align=\"center\">{title}</h1>");
    let opening = [
        "<p align=\"center\">",
        image.as_str(),
        "</p>",
        "",
        heading.as_str(),
        "",
        "<p align=\"center\">",
    ];
    for (i, want) in opening.iter().enumerate() {
        if at(i) != *want {
            fail(i, &format!("{want:?}"));
        }
    }
    let mut i = opening.len();
    let description = i;
    while i < lines.len() && at(i).starts_with("  ") && !at(i).starts_with("  <") {
        i += 1;
    }
    if !(1..=3).contains(&(i - description)) {
        fail(i, "one to three lines of description, then \"</p>\"");
    }
    for want in ["</p>", "", "<p align=\"center\">"] {
        if at(i) != want {
            fail(i, &format!("{want:?}"));
        }
        i += 1;
    }
    let mut badges = Vec::new();
    while i < lines.len() && at(i).starts_with("  <") {
        badges.push(at(i).to_string());
        i += 1;
    }
    for want in ["</p>", "", "---", ""] {
        if at(i) != want {
            fail(i, &format!("{want:?}"));
        }
        i += 1;
    }
    if !at(i).starts_with("## ") {
        fail(i, "the first ## heading");
    }
    badges
}

/// The workspace version, `[workspace.package] version`.
fn workspace_version() -> String {
    let manifest = read(&root().join("Cargo.toml"));
    let mut in_section = false;
    for line in manifest.lines() {
        if line.starts_with('[') {
            in_section = line.trim() == "[workspace.package]";
        } else if in_section && let Some(rest) = line.strip_prefix("version = \"") {
            return rest.trim_end_matches('"').to_string();
        }
    }
    panic!("Cargo.toml has no [workspace.package] version");
}

#[test]
fn readme_follows_the_library_pattern() {
    let path = root().join("README.md");
    let readme = read(&path);
    let badges = header(
        &path,
        &readme,
        "docs/assets/brand/svg/snodra-messaging.svg",
        160,
        "Snodra Messaging (Rust)",
    );
    let expected = [
        format!("{REPOSITORY}/actions/workflows/ci.yml"),
        format!("https://img.shields.io/crates/v/{CORE}"),
        "https://img.shields.io/badge/Rust-".to_string(),
        "https://img.shields.io/badge/tonic-".to_string(),
        "https://snodra.damoreira.com/docs/".to_string(),
        "href=\"LICENSE\"".to_string(),
    ];
    assert_eq!(
        badges.len(),
        expected.len(),
        "the README's badges: {badges:#?}"
    );
    for (badge, needle) in badges.iter().zip(&expected) {
        assert!(
            badge.contains(needle.as_str()),
            "the badge {badge:?} is not {needle:?}"
        );
    }
    assert_eq!(sections(&readme), REPOSITORY_SECTIONS);
    assert!(
        readme.contains(CONTRIBUTING),
        "the README lacks the Contributing sentence"
    );
    let license = format!("## License\n\n[Apache-2.0](LICENSE) {COPYRIGHT}");
    assert!(
        readme.trim_end().ends_with(&license),
        "the README does not end with {license:?}"
    );
    assert!(
        readme.contains("https://snodra.damoreira.com/docs/messaging/rust/testing/"),
        "the README does not link the testing page"
    );
    let lib = read(&root().join("src/lib.rs"));
    assert!(
        lib.contains(README_DOCTESTS),
        "src/lib.rs does not run the README as doctests"
    );
}

#[test]
fn crate_readmes_follow_the_pattern() {
    for (dir, name) in crates() {
        let path = dir.join("README.md");
        assert!(path.is_file(), "{name} has no README.md");
        let readme = read(&path);
        let badges = header(&path, &readme, MASCOT, 120, &name);
        assert_eq!(badges.len(), 3, "{name}: the badges: {badges:#?}");
        assert!(
            badges[0].contains(&format!("href=\"https://crates.io/crates/{name}\""))
                && badges[0].contains(&format!("src=\"https://img.shields.io/crates/v/{name}\"")),
            "{name}: the first badge is not its crates.io version: {}",
            badges[0]
        );
        assert!(
            badges[1].contains("https://img.shields.io/badge/docs-snodra.damoreira.com"),
            "{name}: the second badge is not the docs: {}",
            badges[1]
        );
        assert!(
            badges[2].contains(&format!("{REPOSITORY}/blob/main/LICENSE")),
            "{name}: the third badge is not the license: {}",
            badges[2]
        );
        assert_eq!(sections(&readme), CRATE_SECTIONS, "{name}: the sections");
        assert!(
            readme.contains(CONTRIBUTING),
            "{name} lacks the Contributing sentence"
        );
        let releases = section(&readme, "Releases");
        assert!(
            !releases.contains('\n') && releases.contains(&format!("({REPOSITORY}#releases)")),
            "{name}: Releases is not one line linking {REPOSITORY}#releases: {releases:?}"
        );
        let license =
            format!("## License\n\n[Apache-2.0]({REPOSITORY}/blob/main/LICENSE) {COPYRIGHT}");
        assert!(
            readme.trim_end().ends_with(&license),
            "{name} does not end with {license:?}"
        );

        // crates.io shows the README the manifest names, and its Rust blocks run as doctests.
        let manifest = read(&dir.join("Cargo.toml"));
        assert!(
            manifest.lines().any(|l| l == "readme = \"README.md\""),
            "{name}: Cargo.toml does not set readme = \"README.md\""
        );
        let lib = read(&dir.join("src/lib.rs"));
        assert!(
            lib.contains(README_DOCTESTS),
            "{name}: src/lib.rs does not run the README"
        );
    }
}

#[test]
fn readme_rust_blocks_are_doctests() {
    for path in readmes() {
        let readme = read(&path);
        let mut rust = 0;
        for line in readme.lines() {
            let Some(info) = line.trim_start().strip_prefix("```") else {
                continue;
            };
            if info.is_empty() {
                continue; // a closing fence (an untagged opening one would be Rust to rustdoc)
            }
            let tags: Vec<&str> = info.split(',').map(str::trim).collect();
            if tags[0] == "rust" {
                rust += 1;
                assert!(
                    tags[1..].iter().all(|t| *t == "no_run"),
                    "{}: a Rust block is not compiled: ```{info}",
                    path.display()
                );
            }
        }
        assert!(rust > 0, "{} has no Rust block", path.display());
    }
}

#[test]
fn readme_links_are_public() {
    for path in readmes() {
        let text = prose(&read(&path));
        let mut links = 0;
        for (at, _) in text.match_indices("http") {
            let rest = &text[at..];
            if !(rest.starts_with("https://") || rest.starts_with("http://")) {
                continue;
            }
            let end = rest
                .find(|c: char| c.is_whitespace() || ")>\"'`".contains(c))
                .unwrap_or(rest.len());
            let link = rest[..end].trim_end_matches(['.', ',', ';']);
            links += 1;
            assert!(
                ALLOWED_PREFIXES.iter().any(|p| link.starts_with(p)),
                "{} links to {link}",
                path.display()
            );
        }
        assert!(links > 0, "{} has no links", path.display());
    }
    // crates.io shows a crate's README out of the repository: every link in it is absolute.
    for (dir, name) in crates() {
        let text = prose(&read(&dir.join("README.md")));
        let mut targets = Vec::new();
        for opener in ["](", "src=\"", "href=\""] {
            let close = if opener == "](" { ')' } else { '"' };
            for (at, _) in text.match_indices(opener) {
                let rest = &text[at + opener.len()..];
                targets.push(rest[..rest.find(close).unwrap_or(rest.len())].to_string());
            }
        }
        let relative: Vec<&String> = targets
            .iter()
            .filter(|t| !t.starts_with("https://"))
            .collect();
        assert!(
            relative.is_empty(),
            "{name}'s README has relative links: {relative:?}"
        );
    }
}

/// Every `snodra-messaging… = …` line of every README asks for the minor of the workspace
/// version, `"X.Y"`, which scripts/bump-version.sh writes on release; any other form (a git
/// dependency, an exact version, an inline table) is refused. Each crate README installs its
/// crate (the derive's, the core that re-exports it), and the repository README the core and
/// every add-on.
#[test]
fn install_lines_name_the_minor() {
    let version = workspace_version();
    let minor = version
        .rsplit_once('.')
        .map_or(version.as_str(), |(m, _)| m);
    let want = format!("\"{minor}\"");
    let crates = crates();
    let names: Vec<&str> = crates.iter().map(|(_, n)| n.as_str()).collect();
    for path in readmes() {
        let readme = read(&path);
        let mut installed = Vec::new();
        for line in readme.lines() {
            let Some((name, value)) = line.split_once('=') else {
                continue;
            };
            let name = name.trim();
            if !line.starts_with("snodra-messaging") || name.contains(' ') {
                continue;
            }
            let value = value.split('#').next().unwrap_or_default().trim();
            assert_eq!(
                value,
                want,
                "{}: the install line {line:?} does not ask for {want}",
                path.display()
            );
            assert!(
                name == CORE || names.contains(&name),
                "{}: {name} is not a crate of this repository",
                path.display()
            );
            installed.push(name.to_string());
        }
        let expected: Vec<&str> = if path == root().join("README.md") {
            names
                .iter()
                .copied()
                .filter(|n| *n != MACROS)
                .chain([CORE])
                .collect()
        } else {
            let (_, name) = crates
                .iter()
                .find(|(dir, _)| dir.join("README.md") == path)
                .expect("a crate README");
            vec![if name == MACROS { CORE } else { name.as_str() }]
        };
        for name in expected {
            assert!(
                installed.iter().any(|i| i == name),
                "{} has no install line for {name}",
                path.display()
            );
        }
    }
}
