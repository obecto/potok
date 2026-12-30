/// Which inputs of `combine_latest` lead to a result when they have a new value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EmitOn {
    /// Both.
    #[default]
    Any,
    /// Only the stream on which `combine_latest_on` is called.
    Left,
    /// Only the stream that is passed to it.
    Right,
}

/// The latest value of two inputs. Both forms of `combine_latest` use it.
pub(crate) struct Latest<A, B> {
    left: Option<A>,
    right: Option<B>,
    emit_on: EmitOn,
}

impl<A: Clone, B: Clone> Latest<A, B> {
    pub(crate) fn new(emit_on: EmitOn) -> Self {
        Self {
            left: None,
            right: None,
            emit_on,
        }
    }

    /// Takes the new values first and only then looks at the pair, so values that arrive together
    /// are never seen apart.
    pub(crate) fn update(&mut self, left: Option<A>, right: Option<B>) -> Option<(A, B)> {
        let emit = match self.emit_on {
            EmitOn::Any => left.is_some() || right.is_some(),
            EmitOn::Left => left.is_some(),
            EmitOn::Right => right.is_some(),
        };
        if left.is_some() {
            self.left = left;
        }
        if right.is_some() {
            self.right = right;
        }
        if !emit {
            return None;
        }
        Some((self.left.clone()?, self.right.clone()?))
    }

    /// Whether another result is possible, given which inputs can still send something.
    pub(crate) fn can_emit(&self, left_open: bool, right_open: bool) -> bool {
        let on_left = left_open && self.emit_on != EmitOn::Right;
        let on_right = right_open && self.emit_on != EmitOn::Left;
        on_left && (right_open || self.right.is_some())
            || on_right && (left_open || self.left.is_some())
    }
}
