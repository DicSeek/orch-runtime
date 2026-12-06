use std::collections::HashMap;

use crate::domain::{Access, GraphSpec};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PathProjection {
    pub prefix: String,
    pub is_dir_prefix: bool,
    pub source_pattern: String,
}

impl PathProjection {
    pub fn display_rule(&self) -> &str {
        if self.prefix.is_empty() {
            "<repo_root>"
        } else {
            &self.prefix
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GraphPathConflict {
    pub node_a: String,
    pub node_b: String,
    pub overlap_rule: String,
}

fn contains_wildcard(segment: &str) -> bool {
    segment.contains(['*', '?', '[', '{'])
}

pub fn project_glob(pattern: &str) -> PathProjection {
    let segments: Vec<&str> = pattern
        .split(['/', '\\'])
        .filter(|s| !s.is_empty())
        .collect();
    if segments.is_empty() {
        return PathProjection {
            prefix: String::new(),
            is_dir_prefix: true,
            source_pattern: pattern.to_owned(),
        };
    }

    if let Some(wild_idx) = segments.iter().position(|seg| contains_wildcard(seg)) {
        if wild_idx == 0 {
            return PathProjection {
                prefix: String::new(),
                is_dir_prefix: true,
                source_pattern: pattern.to_owned(),
            };
        }
        return PathProjection {
            prefix: segments[..wild_idx].join("/").to_ascii_lowercase(),
            is_dir_prefix: true,
            source_pattern: pattern.to_owned(),
        };
    }

    PathProjection {
        prefix: segments.join("/").to_ascii_lowercase(),
        is_dir_prefix: false,
        source_pattern: pattern.to_owned(),
    }
}

pub fn project_allowed_globs(allowed_globs: &[String]) -> Vec<PathProjection> {
    if allowed_globs.is_empty() {
        return vec![PathProjection {
            prefix: String::new(),
            is_dir_prefix: true,
            source_pattern: String::new(),
        }];
    }
    allowed_globs.iter().map(|g| project_glob(g)).collect()
}

pub fn projection_from_reserved(normalized_path: &str) -> PathProjection {
    let norm = normalized_path
        .replace('\\', "/")
        .trim_matches('/')
        .to_ascii_lowercase();
    PathProjection {
        is_dir_prefix: norm.is_empty(),
        prefix: norm.clone(),
        source_pattern: norm,
    }
}

fn is_path_ancestor_ci(ancestor: &str, child: &str) -> bool {
    child.len() > ancestor.len()
        && child.as_bytes()[ancestor.len()] == b'/'
        && child[..ancestor.len()].eq_ignore_ascii_case(ancestor)
}

pub fn projections_overlap(a: &PathProjection, b: &PathProjection) -> bool {
    let ap = a.prefix.as_str();
    let bp = b.prefix.as_str();
    if ap.is_empty() || bp.is_empty() {
        return true;
    }
    if ap.eq_ignore_ascii_case(bp) {
        return true;
    }
    is_path_ancestor_ci(ap, bp) || is_path_ancestor_ci(bp, ap)
}

pub fn format_overlap_rule(a: &PathProjection, b: &PathProjection) -> String {
    if a.prefix.eq_ignore_ascii_case(&b.prefix) {
        a.display_rule().to_owned()
    } else {
        format!("{} <-> {}", a.display_rule(), b.display_rule())
    }
}

pub fn find_overlapping_projection<'a>(
    a: &'a [PathProjection],
    b: &'a [PathProjection],
) -> Option<(&'a PathProjection, &'a PathProjection)> {
    for pa in a {
        for pb in b {
            if projections_overlap(pa, pb) {
                return Some((pa, pb));
            }
        }
    }
    None
}

fn is_base_from_ancestor<'a>(
    ancestor: &str,
    mut current: &'a str,
    base_map: &HashMap<&'a str, Option<&'a str>>,
    max_steps: usize,
) -> bool {
    for _ in 0..max_steps {
        let Some(Some(parent)) = base_map.get(current) else {
            return false;
        };
        if *parent == ancestor {
            return true;
        }
        current = parent;
    }
    false
}

pub fn validate_graph_write_conflicts(graph: &GraphSpec) -> Result<(), GraphPathConflict> {
    let base_map: HashMap<&str, Option<&str>> = graph
        .nodes
        .iter()
        .map(|n| (n.node_id.as_str(), n.base_from.as_deref()))
        .collect();

    let write_nodes: Vec<_> = graph
        .nodes
        .iter()
        .filter(|n| n.brief.access == Access::Write)
        .map(|n| (&n.node_id, project_allowed_globs(&n.brief.allowed_globs)))
        .collect();

    for i in 0..write_nodes.len() {
        for j in (i + 1)..write_nodes.len() {
            let (node_a, proj_a) = &write_nodes[i];
            let (node_b, proj_b) = &write_nodes[j];
            if let Some((pa, pb)) = find_overlapping_projection(proj_a, proj_b) {
                let has_chain = is_base_from_ancestor(node_a, node_b, &base_map, graph.nodes.len())
                    || is_base_from_ancestor(node_b, node_a, &base_map, graph.nodes.len());
                if !has_chain {
                    return Err(GraphPathConflict {
                        node_a: (*node_a).clone(),
                        node_b: (*node_b).clone(),
                        overlap_rule: format_overlap_rule(pa, pb),
                    });
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_projection_normalizes_case_separators_and_wildcards() {
        let exact = project_glob(r"src\Auth\Login.rs");
        assert_eq!(exact.prefix, "src/auth/login.rs");
        assert!(!exact.is_dir_prefix);

        let dir = project_glob("src/Auth/**");
        assert_eq!(dir.prefix, "src/auth");
        assert!(dir.is_dir_prefix);

        let partial = project_glob("src/auth/user_*.rs");
        assert_eq!(partial.prefix, "src/auth");
        assert!(partial.is_dir_prefix);

        let root = project_glob("**/*.rs");
        assert_eq!(root.prefix, "");
        assert!(root.is_dir_prefix);
    }

    #[test]
    fn projections_overlap_handles_case_ancestors_and_disjoint_siblings() {
        let login = project_glob("src/Auth/login.rs");
        let auth_dir = project_glob("src/auth/**");
        let new_file = project_glob("src/auth/helper.rs");
        let other_dir = project_glob("src/auth_v2/**");

        assert!(projections_overlap(&login, &auth_dir));
        assert!(projections_overlap(&auth_dir, &new_file));
        assert!(!projections_overlap(&login, &new_file));
        assert!(!projections_overlap(&auth_dir, &other_dir));
        assert!(projections_overlap(&project_glob("**"), &login));
    }
}
