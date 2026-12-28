use std::{
    cmp::{max, min},
    fmt,
};

#[derive(Copy, Clone, Debug)]
pub struct Range {
    pub start: usize,
    pub length: usize,
}

impl fmt::Display for Range {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}, {}]", self.start, self.start + self.length - 1)
    }
}

impl Range {
    pub fn new(start: usize, length: usize) -> Range {
        Range { start, length }
    }

    pub fn end(&self) -> usize {
        self.start + self.length
    }
}

#[derive(Debug, Clone, Default)]
pub struct RangeSet {
    ranges: Vec<Range>,
}

impl fmt::Display for RangeSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(")?;
        for range in self.ranges.iter() {
            write!(f, "{range}")?;
        }
        write!(f, ")")
    }
}

impl RangeSet {
    pub fn new() -> RangeSet {
        RangeSet {
            ranges: Vec::<Range>::new(),
        }
    }

    /// Remove the next pending interval at or beyond the cursor,
    /// wrapping around if only older data remains. A distant seek leaves
    /// the prefix in the set for eventual cache completion.
    pub(crate) fn take_next(&mut self, cursor: usize, minimum: usize) -> Option<Range> {
        if self.ranges.is_empty() {
            return None;
        }
        let i = self.ranges.partition_point(|range| range.end() <= cursor);
        if i == self.ranges.len() {
            return Some(self.ranges.remove(0));
        }
        let range = &mut self.ranges[i];
        if cursor > range.start && cursor - range.start >= minimum {
            let tail = Range::new(cursor, range.end() - cursor);
            range.length = cursor - range.start;
            return Some(tail);
        }
        Some(self.ranges.remove(i))
    }

    pub fn len(&self) -> usize {
        self.ranges.iter().map(|r| r.length).sum()
    }

    /// Yield holes in a bounded window in ascending order. The sentinel
    /// at the end emits a trailing hole even when the set is empty.
    pub fn gaps(&self, window: Range) -> impl Iterator<Item = Range> + '_ {
        let end = window.end();
        let mut cursor = window.start;
        let first = self.ranges.partition_point(|r| r.end() <= cursor);
        self.ranges[first..]
            .iter()
            .copied()
            .take_while(move |r| r.start < end)
            .chain(std::iter::once(Range::new(end, 0)))
            .filter_map(move |r| {
                let start = cursor;
                cursor = r.end();
                (start < r.start).then(|| Range::new(start, r.start - start))
            })
    }

    pub fn contains(&self, value: usize) -> bool {
        for range in self.ranges.iter() {
            if value < range.start {
                return false;
            } else if range.start <= value && value < range.end() {
                return true;
            }
        }
        false
    }

    pub fn contained_length_from_value(&self, value: usize) -> usize {
        for range in self.ranges.iter() {
            if value < range.start {
                return 0;
            } else if range.start <= value && value < range.end() {
                return range.end() - value;
            }
        }
        0
    }

    #[allow(dead_code)]
    pub fn contains_range_set(&self, other: &RangeSet) -> bool {
        for range in other.ranges.iter() {
            if self.contained_length_from_value(range.start) < range.length {
                return false;
            }
        }
        true
    }

    pub fn add_range(&mut self, range: &Range) {
        if range.length == 0 {
            // the interval is empty -> nothing to do.
            return;
        }

        for index in 0..self.ranges.len() {
            // the new range is clear of any ranges we already iterated over.
            if range.end() < self.ranges[index].start {
                // the new range starts after anything we already passed and ends before the next range starts (they don't touch) -> insert it.
                self.ranges.insert(index, *range);
                return;
            } else if range.start <= self.ranges[index].end()
                && self.ranges[index].start <= range.end()
            {
                // the new range overlaps (or touches) the first range. They are to be merged.
                // In addition we might have to merge further ranges in as well.

                let mut new_range = *range;

                while index < self.ranges.len() && self.ranges[index].start <= new_range.end() {
                    let new_end = max(new_range.end(), self.ranges[index].end());
                    new_range.start = min(new_range.start, self.ranges[index].start);
                    new_range.length = new_end - new_range.start;
                    self.ranges.remove(index);
                }

                self.ranges.insert(index, new_range);
                return;
            }
        }

        // the new range is after everything else -> just add it
        self.ranges.push(*range);
    }

    #[allow(dead_code)]
    pub fn add_range_set(&mut self, other: &RangeSet) {
        for range in other.ranges.iter() {
            self.add_range(range);
        }
    }

    #[allow(dead_code)]
    pub fn union(&self, other: &RangeSet) -> RangeSet {
        let mut result = self.clone();
        result.add_range_set(other);
        result
    }

    pub fn subtract_range(&mut self, range: &Range) {
        if range.length == 0 {
            return;
        }

        for index in 0..self.ranges.len() {
            // the ranges we already passed don't overlap with the range to remove

            if range.end() <= self.ranges[index].start {
                // the remaining ranges are past the one to subtract. -> we're done.
                return;
            } else if range.start <= self.ranges[index].start
                && self.ranges[index].start < range.end()
            {
                // the range to subtract started before the current range and reaches into the current range
                // -> we have to remove the beginning of the range or the entire range and do the same for following ranges.

                while index < self.ranges.len() && self.ranges[index].end() <= range.end() {
                    self.ranges.remove(index);
                }

                if index < self.ranges.len() && self.ranges[index].start < range.end() {
                    self.ranges[index].length -= range.end() - self.ranges[index].start;
                    self.ranges[index].start = range.end();
                }

                return;
            } else if range.end() < self.ranges[index].end() {
                // the range to subtract punches a hole into the current range -> we need to create two smaller ranges.

                let first_range = Range {
                    start: self.ranges[index].start,
                    length: range.start - self.ranges[index].start,
                };

                self.ranges[index].length -= range.end() - self.ranges[index].start;
                self.ranges[index].start = range.end();

                self.ranges.insert(index, first_range);

                return;
            } else if range.start < self.ranges[index].end() {
                // the range truncates the existing range -> truncate the range. Let the for loop take care of overlaps with other ranges.
                self.ranges[index].length = range.start - self.ranges[index].start;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn draining_at_changing_cursors_returns_each_reserved_byte_once() {
        for mask in 0..256 {
            for first in 0..=8 {
                for minimum in [0, 1, 3, 16] {
                    let mut queued = RangeSet::new();
                    for bit in (0..8).rev() {
                        if mask & (1 << bit) != 0 {
                            queued.add_range(&Range::new(bit, 1));
                        }
                    }
                    let mut remaining = mask;
                    let mut cursor = first;
                    while let Some(range) = queued.take_next(cursor, minimum) {
                        assert!(range.length > 0 && range.end() <= 8);
                        for bit in range.start..range.end() {
                            assert_ne!(remaining & (1 << bit), 0);
                            remaining &= !(1 << bit);
                        }
                        cursor = (cursor + 5) % 9;
                    }
                    assert_eq!(remaining, 0);
                }
            }
        }
    }

    #[test]
    fn gaps_cover_only_missing_bytes_in_every_window() {
        for mask in 0..256 {
            let mut set = RangeSet::new();
            for i in 0..8 {
                if mask & (1 << i) != 0 {
                    set.add_range(&Range::new(i, 1));
                }
            }
            for start in 0..=8 {
                for end in start..=8 {
                    let mut gaps = set
                        .gaps(Range::new(start, end - start))
                        .flat_map(|r| r.start..r.end());
                    assert!(
                        gaps.by_ref()
                            .eq((start..end).filter(|i| mask & (1 << i) == 0))
                    );
                }
            }
        }
    }
}
