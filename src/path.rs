use std::{cell::RefCell, cmp::Ordering, collections::{BinaryHeap, HashMap}};

#[derive(Debug)]
pub struct Node<'a> {
    pub neighbors: RefCell<Vec<(&'a Node<'a>, u64)>>,
    pub id: String,
}

impl Eq for Node<'_> {
    
}

impl PartialEq for Node<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl std::hash::Hash for Node<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

struct ScoredNode<'a>(&'a Node<'a>, u64);

impl Eq for ScoredNode<'_> {
    
}

impl PartialEq for ScoredNode<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.1 == other.1
    }
}

impl Ord for ScoredNode<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        other.1.cmp(&self.1)
    }
}

impl PartialOrd for ScoredNode<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn reconstruct_path<'a>(came_from: &HashMap<&'a Node<'a>, &'a Node<'a>>, mut current: &'a Node<'a>) -> Vec<&'a Node<'a>> {
    let mut path = vec![current];
    while let Some(&node) = came_from.get(current) {
        current = node;
        path.push(node);
    };

    path.reverse();
    path
}

pub fn shortest_route<'a>(start: &'a Node<'a>, end: &'a Node<'a>, h: impl Fn(&'a Node<'a>) -> u64) -> Vec<&'a Node<'a>> {
    let mut discovered = BinaryHeap::new();
    discovered.push(ScoredNode(start, h(start)));

    let mut came_from = HashMap::new();
    let mut gScore = HashMap::new();
    gScore.insert(start, 0);
    
    while let Some(ScoredNode(current, _)) = discovered.pop() {
        if current == end {
            return reconstruct_path(&came_from, current)
        }

        for (neighbor, distance) in &*current.neighbors.borrow() {
            let tentative_gScore = gScore.get(current).map(|x| x + distance).unwrap_or(u64::MAX);

            if tentative_gScore < *gScore.get(neighbor).unwrap_or(&u64::MAX) {
                came_from.insert(neighbor, current);
                gScore.insert(neighbor, tentative_gScore);
                discovered.push(ScoredNode(neighbor, tentative_gScore + h(&neighbor)));
            }
        }
    };

    panic!();
}


