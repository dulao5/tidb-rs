//! go-file: pkg/util/texttree/texttree.go
//!
//! Text tree formatting for EXPLAIN plan output (`Indent4Child`, `PrettyIdentifier`).

/// TreeBody indicates the current operator sub-tree is not finished, still
/// has child operators to be attached on.
pub const TREE_BODY: char = '│';
/// TreeMiddleNode indicates this operator is not the last child of the
/// current sub-tree rooted by its parent.
pub const TREE_MIDDLE_NODE: char = '├';
/// TreeLastNode indicates this operator is the last child of the current
/// sub-tree rooted by its parent.
pub const TREE_LAST_NODE: char = '└';
/// TreeGap is used to represent the gap between the branches of the tree.
pub const TREE_GAP: char = ' ';
/// TreeNodeIdentifier is used to replace the treeGap once we need to attach
/// a node to a sub-tree.
pub const TREE_NODE_IDENTIFIER: char = '─';

/// Indent4Child appends more blank to the `indent` string.
// go: Indent4Child L1
pub fn indent4_child(indent: &str, is_last_child: bool) -> String {
    if !is_last_child {
        let mut out = String::with_capacity(indent.len() + TREE_BODY.len_utf8() + 1);
        out.push_str(indent);
        out.push(TREE_BODY);
        out.push(TREE_GAP);
        return out;
    }

    // If the current node is the last node of the current operator tree, we
    // need to end this sub-tree by changing the closest treeBody to a treeGap.
    let mut indent_chars: Vec<char> = indent.chars().collect();
    for ch in indent_chars.iter_mut().rev() {
        if *ch == TREE_BODY {
            *ch = TREE_GAP;
            break;
        }
    }
    indent_chars.push(TREE_BODY);
    indent_chars.push(TREE_GAP);
    indent_chars.into_iter().collect()
}

/// PrettyIdentifier returns a pretty identifier which contains indent and tree node hierarchy indicator.
// go: PrettyIdentifier L1
pub fn pretty_identifier(id: &str, indent: &str, is_last_child: bool) -> String {
    if indent.is_empty() {
        return id.to_owned();
    }

    let mut indent_chars: Vec<char> = indent.chars().collect();
    for ch in indent_chars.iter_mut().rev() {
        if *ch != TREE_BODY {
            continue;
        }
        // Here we attach a new node to the current sub-tree by changing
        // the closest treeBody to a:
        // 1. treeLastNode, if this operator is the last child.
        // 2. treeMiddleNode, if this operator is not the last child..
        if is_last_child {
            *ch = TREE_LAST_NODE;
        } else {
            *ch = TREE_MIDDLE_NODE;
        }
        break;
    }

    // Replace the treeGap between the treeBody and the node to a
    // treeNodeIdentifier.
    if let Some(last) = indent_chars.last_mut() {
        *last = TREE_NODE_IDENTIFIER;
    }
    let mut out: String = indent_chars.into_iter().collect();
    out.push_str(id);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn texttree_matches_go() {
        assert_eq!(
            pretty_identifier("TableReader_5", "", true),
            "TableReader_5"
        );
        let c1 = indent4_child("", true);
        assert_eq!(c1, "│ ");
        assert_eq!(
            pretty_identifier("TableRangeScan_4", &c1, true),
            "└─TableRangeScan_4"
        );
        assert_eq!(
            pretty_identifier("IndexRangeScan_4", &c1, false),
            "├─IndexRangeScan_4"
        );
        let c2_mid = indent4_child(&c1, false);
        assert_eq!(c2_mid, "│ │ ");
        assert_eq!(
            pretty_identifier("Selection_3", &c2_mid, true),
            "│ └─Selection_3"
        );
        let c2_last = indent4_child(&c1, true);
        assert_eq!(c2_last, "  │ ");
        assert_eq!(
            pretty_identifier("TableRowIDScan_5", &c2_last, true),
            "  └─TableRowIDScan_5"
        );
    }
}
