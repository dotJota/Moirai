use crate::commitment::wire_id::{StableEventId, StableReplicaId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
pub enum VoteEncoding {
    Previous,
    Explicit(StableReplicaId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
pub enum PartialReference {
    Absent,
    PreviousOwnEvent,
    Explicit(StableEventId),
}

/// Commitment instructions carried by an event until causal delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
pub struct SupportOp<O> {
    pub op: O,
    pub vote: VoteEncoding,
    pub is_partial: bool,
    pub last_partial: PartialReference,
}

impl<O> SupportOp<O> {
    /// Construct a payload with explicit identities.
    pub fn new(
        op: O,
        vote: StableReplicaId,
        is_partial: bool,
        last_partial: Option<StableEventId>,
    ) -> Self {
        Self {
            op,
            vote: VoteEncoding::Explicit(vote),
            is_partial,
            last_partial: last_partial.map_or(PartialReference::Absent, PartialReference::Explicit),
        }
    }

    pub fn get_child_op(&self) -> O
    where
        O: Clone,
    {
        self.op.clone()
    }
}

#[cfg(feature = "serde")]
mod serialization {
    use super::*;
    use serde::{
        Deserialize, Deserializer, Serialize, Serializer,
        de::{Error, SeqAccess, Visitor},
        ser::{SerializeStruct, SerializeTuple},
    };
    use std::{fmt, marker::PhantomData};

    impl<O> SupportOp<O> {
        fn valid(&self) -> bool {
            self.is_partial || self.last_partial == PartialReference::Absent
        }
    }

    impl<O: Serialize> Serialize for SupportOp<O> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            if !self.valid() {
                return Err(serde::ser::Error::custom(
                    "non-partial vertex has a partial reference",
                ));
            }
            if serializer.is_human_readable() {
                let mut fields = serializer.serialize_struct("SupportOp", 4)?;
                fields.serialize_field("op", &self.op)?;
                fields.serialize_field("vote", &self.vote)?;
                fields.serialize_field("is_partial", &self.is_partial)?;
                fields.serialize_field("last_partial", &self.last_partial)?;
                return fields.end();
            }

            let explicit_vote = matches!(self.vote, VoteEncoding::Explicit(_));
            let reference_mode = match self.last_partial {
                PartialReference::Absent => 0,
                PartialReference::PreviousOwnEvent => 1,
                PartialReference::Explicit(_) => 2,
            };
            let control =
                u8::from(explicit_vote) | (u8::from(self.is_partial) << 1) | (reference_mode << 2);
            let mut tuple = serializer.serialize_tuple(
                2 + usize::from(explicit_vote) + usize::from(reference_mode == 2),
            )?;
            tuple.serialize_element(&control)?;
            if let VoteEncoding::Explicit(vote) = self.vote {
                tuple.serialize_element(&vote)?;
            }
            if let PartialReference::Explicit(reference) = self.last_partial {
                tuple.serialize_element(&reference)?;
            }
            tuple.serialize_element(&self.op)?;
            tuple.end()
        }
    }

    impl<'de, O: Deserialize<'de>> Deserialize<'de> for SupportOp<O> {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            #[derive(Deserialize)]
            struct Readable<O> {
                op: O,
                vote: VoteEncoding,
                is_partial: bool,
                last_partial: PartialReference,
            }
            if deserializer.is_human_readable() {
                let Readable {
                    op,
                    vote,
                    is_partial,
                    last_partial,
                } = Readable::deserialize(deserializer)?;
                let payload = Self {
                    op,
                    vote,
                    is_partial,
                    last_partial,
                };
                return if payload.valid() {
                    Ok(payload)
                } else {
                    Err(Error::custom("non-partial vertex has a partial reference"))
                };
            }
            // Bincode tuples have no length prefix. The maximum arity lets
            // the visitor read exactly the fields selected by the control byte.
            deserializer.deserialize_tuple(4, Compact(PhantomData))
        }
    }

    struct Compact<O>(PhantomData<O>);

    impl<'de, O: Deserialize<'de>> Visitor<'de> for Compact<O> {
        type Value = SupportOp<O>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a compact commitment payload")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            fn read<'de, T: Deserialize<'de>, A: SeqAccess<'de>>(
                seq: &mut A,
            ) -> Result<T, A::Error> {
                seq.next_element()?
                    .ok_or_else(|| Error::custom("truncated commitment payload"))
            }

            let control: u8 = read(&mut seq)?;
            let is_partial = control & 2 != 0;
            let reference_mode = (control >> 2) & 3;
            if control & 0xf0 != 0 || reference_mode == 3 || (!is_partial && reference_mode != 0) {
                return Err(Error::custom("invalid commitment control byte"));
            }
            let vote = if control & 1 != 0 {
                VoteEncoding::Explicit(read(&mut seq)?)
            } else {
                VoteEncoding::Previous
            };
            let last_partial = match reference_mode {
                0 => PartialReference::Absent,
                1 => PartialReference::PreviousOwnEvent,
                _ => PartialReference::Explicit(read(&mut seq)?),
            };
            Ok(SupportOp {
                op: read(&mut seq)?,
                vote,
                is_partial,
                last_partial,
            })
        }
    }
}
