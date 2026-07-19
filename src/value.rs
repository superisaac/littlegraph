#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Value {
    Null,
}

#[derive(Clone, Debug, PartialEq)]
pub struct NodeValue {
    pub id: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelationshipValue {
    pub id: String,
}
