use crate::value::Value;

#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub optional_match: bool,
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub distinct: bool,
    pub returns: ReturnProjection,
    pub order_by: Vec<OrderItem>,
    pub skip: Option<RowCount>,
    pub limit: Option<RowCount>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Pattern {
    pub start: NodePattern,
    pub chains: Vec<PatternChain>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PatternChain {
    pub left_variable: Option<String>,
    pub relationship: RelationshipPattern,
    pub node: NodePattern,
}

#[derive(Clone, Debug, PartialEq)]
pub struct NodePattern {
    pub variable: Option<String>,
    pub labels: Vec<String>,
    pub properties: Vec<PropertyPredicate>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelationshipPattern {
    pub variable: Option<String>,
    pub types: Vec<String>,
    pub direction: Direction,
    pub variable_length: bool,
    pub min_hops: usize,
    pub max_hops: Option<usize>,
    pub properties: Vec<PropertyPredicate>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Outgoing,
    Incoming,
    Undirected,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PropertyPredicate {
    pub key: String,
    pub expression: Expression,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Expression {
    Literal(Value),
    Parameter(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Predicate {
    Comparison {
        left: Operand,
        operator: ComparisonOperator,
        right: Operand,
    },
    In {
        item: Operand,
        list: Operand,
    },
    StringMatch {
        left: Operand,
        operator: StringOperator,
        right: Operand,
    },
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
    Not(Box<Predicate>),
    IsNull(Operand),
    IsNotNull(Operand),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Operand {
    Literal(Value),
    Parameter(String),
    Property { variable: String, key: String },
    Variable(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ComparisonOperator {
    Equal,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StringOperator {
    StartsWith,
    EndsWith,
    Contains,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReturnItem {
    pub expression: ReturnExpression,
    pub alias: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ReturnExpression {
    Star,
    Variable(String),
    Property { variable: String, key: String },
    PropertyWildcard(String),
    Scalar(Expression),
    Labels(String),
    Type(String),
    Properties(String),
    Keys(String),
    ElementId(String),
    CountStar,
    CountVariable(String),
    CountDistinctVariable(String),
    CountProperty { variable: String, key: String },
    CountDistinctProperty { variable: String, key: String },
}

#[derive(Clone, Debug, PartialEq)]
pub enum ReturnProjection {
    Items(Vec<ReturnItem>),
    Star,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OrderItem {
    pub item: ReturnItem,
    pub direction: OrderDirection,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderDirection {
    Ascending,
    Descending,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowCount {
    Literal(i64),
    Parameter(String),
    InvalidLiteral(String),
}
