#![allow(dead_code)]

use std::collections::BTreeMap;

use crate::value::Value;

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
pub enum Statement {
    Single(Query),
    Sequence(Vec<(Statement, QueryOptions)>),
    WriteSequence(Vec<Statement>),
    Create(CreateStatement),
    Insert(CreateStatement),
    Replace(CreateStatement),
    ReplaceMatchedNode(ReplaceMatchedNodeStatement),
    ReplaceMatchedRelationship(ReplaceMatchedRelationshipStatement),
    CreateRelationship(CreateRelationshipStatement),
    InsertRelationship(CreateRelationshipStatement),
    ReplaceRelationship(CreateRelationshipStatement),
    Set(SetStatement),
    Foreach(ForeachStatement),
    Delete(DeleteStatement),
    Remove(RemoveStatement),
    Merge(MergeStatement),
}

#[derive(Clone, Debug, PartialEq)]
pub struct CreateStatement {
    pub node: NodePattern,
    pub returns: ReturnProjection,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CreateRelationshipStatement {
    pub matches: Vec<MatchClause>,
    pub pattern: Pattern,
    pub returns: ReturnProjection,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReplaceMatchedNodeStatement {
    pub matches: Vec<MatchClause>,
    pub node: NodePattern,
    pub returns: ReturnProjection,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReplaceMatchedRelationshipStatement {
    pub matches: Vec<MatchClause>,
    pub pattern: Pattern,
    pub relationship_variable: String,
    pub returns: ReturnProjection,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SetStatement {
    pub matches: Vec<MatchClause>,
    pub items: Vec<SetItem>,
    pub returns: ReturnProjection,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ForeachStatement {
    pub matches: Vec<MatchClause>,
    pub variable: String,
    pub expression: Expression,
    pub items: Vec<SetItem>,
    pub returns: ReturnProjection,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SetItem {
    Property {
        variable: String,
        key: String,
        expression: Expression,
    },
    NestedProperty {
        variable: String,
        path: Vec<String>,
        expression: Expression,
    },
    PropertiesMerge {
        variable: String,
        expression: Expression,
    },
    PropertiesReplace {
        variable: String,
        expression: Expression,
    },
    Label {
        variable: String,
        labels: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct DeleteStatement {
    pub matches: Vec<MatchClause>,
    pub variables: Vec<String>,
    pub detach: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RemoveStatement {
    pub matches: Vec<MatchClause>,
    pub items: Vec<RemoveItem>,
    pub returns: ReturnProjection,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RemoveItem {
    Property {
        variable: String,
        key: String,
    },
    NestedProperty {
        variable: String,
        path: Vec<String>,
    },
    Label {
        variable: String,
        labels: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum MergeStatement {
    Node {
        node: NodePattern,
        actions: Vec<MergeAction>,
        returns: ReturnProjection,
    },
    Relationship {
        matches: Vec<MatchClause>,
        pattern: Pattern,
        actions: Vec<MergeAction>,
        returns: ReturnProjection,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct MergeAction {
    pub branch: MergeBranch,
    pub items: Vec<SetItem>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeBranch {
    OnCreate,
    OnMatch,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UnionPart {
    pub all: bool,
    pub query: Query,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SchemaCommand {
    CreateIndex {
        name: String,
        index_type: String,
        entity_type: crate::storage_interface::SchemaEntityType,
        entity_token: String,
        property_keys: Vec<String>,
        if_not_exists: bool,
        options: Option<Expression>,
    },
    DropIndex {
        name: String,
        if_exists: bool,
    },
    CreateConstraint {
        name: String,
        entity_type: crate::storage_interface::SchemaEntityType,
        entity_token: String,
        property_keys: Vec<String>,
        constraint_type: String,
    },
    DropConstraint {
        name: String,
        if_exists: bool,
    },
    Unsupported(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum AdminCommand {
    Show(Box<ShowCommand>),
    ShowDatabases,
    ShowIndexes,
    ShowConstraints,
    ShowProcedures,
    ShowFunctions,
    ShowSupportedPrivileges,
    ShowServers,
    ShowCurrentUser,
    ShowTransactions,
    ShowAliases,
    ShowUsers,
    ShowUsersWithAuth,
    ShowRoles,
    ShowSettings,
    ShowPrivileges,
    Unsupported(String),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ShowCommand {
    pub source: AdminCommand,
    pub filter: Option<ShowFilter>,
    pub projection: Query,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ShowFilter {
    Database(Expression),
    IndexType(&'static str),
    ConstraintType {
        kind: &'static str,
        entity: Option<crate::storage_interface::SchemaEntityType>,
    },
    UserDefinedFunctions,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub options: QueryOptions,
    pub graph_selection: Option<Expression>,
    pub finish: bool,
    pub next: bool,
    pub next_segments: Vec<Query>,
    pub union_parts: Vec<UnionPart>,
    pub when: bool,
    pub when_branches: Vec<WhenBranch>,
    pub update: Option<RowUpdate>,
    pub transaction_subqueries: Vec<TransactionSubquery>,
    pub schema_commands: Vec<SchemaCommand>,
    pub admin_commands: Vec<AdminCommand>,
    pub has_initial_match: bool,
    pub optional_match: bool,
    pub pattern: Pattern,
    pub patterns: Vec<Pattern>,
    pub predicate: Option<Predicate>,
    pub extra_matches: Vec<MatchClause>,
    pub unwinds: Vec<UnwindClause>,
    pub load_csv: Vec<LoadCsvClause>,
    pub start: Vec<StartClause>,
    pub post_unwind_matches: Vec<MatchClause>,
    pub procedure_calls: Vec<ProcedureCall>,
    pub post_procedure_unwinds: Vec<UnwindClause>,
    pub post_procedure_matches: Vec<MatchClause>,
    pub with: Option<WithProjection>,
    pub with_predicate: Option<Predicate>,
    pub with_order_by: Vec<OrderItem>,
    pub with_skip: Option<RowCount>,
    pub with_limit: Option<RowCount>,
    pub post_with_unwinds: Vec<UnwindClause>,
    pub post_with_matches: Vec<MatchClause>,
    pub post_with_procedure_calls: Vec<ProcedureCall>,
    pub post_with_procedure_unwinds: Vec<UnwindClause>,
    pub post_with_procedure_matches: Vec<MatchClause>,
    pub post_with_with: Option<WithProjection>,
    pub post_with_with_predicate: Option<Predicate>,
    pub post_with_with_order_by: Vec<OrderItem>,
    pub post_with_with_skip: Option<RowCount>,
    pub post_with_with_limit: Option<RowCount>,
    pub post_with_with_unwinds: Vec<UnwindClause>,
    pub post_with_with_matches: Vec<MatchClause>,
    pub post_with_with_procedure_calls: Vec<ProcedureCall>,
    pub post_with_with_procedure_unwinds: Vec<UnwindClause>,
    pub post_with_with_procedure_matches: Vec<MatchClause>,
    pub post_with_with_calls: Vec<CallSubquery>,
    pub calls: Vec<CallSubquery>,
    pub post_call_unwinds: Vec<UnwindClause>,
    pub post_call_matches: Vec<MatchClause>,
    pub post_call_with: Option<WithProjection>,
    pub post_call_with_predicate: Option<Predicate>,
    pub post_call_with_order_by: Vec<OrderItem>,
    pub post_call_with_skip: Option<RowCount>,
    pub post_call_with_limit: Option<RowCount>,
    pub post_call_with_unwinds: Vec<UnwindClause>,
    pub post_call_with_matches: Vec<MatchClause>,
    pub distinct: bool,
    pub returns: ReturnProjection,
    pub implicit_return: bool,
    pub order_by: Vec<OrderItem>,
    pub skip: Option<RowCount>,
    pub limit: Option<RowCount>,
}

impl Query {
    pub(crate) fn has_row_update(&self) -> bool {
        self.update.is_some()
            || self.next_segments.iter().any(Self::has_row_update)
            || self
                .union_parts
                .iter()
                .any(|part| part.query.has_row_update())
            || self
                .when_branches
                .iter()
                .any(|branch| branch.query.has_row_update())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum RowUpdate {
    Sequence(Vec<RowUpdate>),
    CreateNode(NodePattern),
    InsertNode(NodePattern),
    ReplaceNode(NodePattern),
    CreateRelationship(Pattern),
    InsertRelationship(Pattern),
    ReplaceRelationship(Pattern),
    DeleteItems {
        variables: Vec<String>,
        detach: bool,
    },
    Set(SetItem),
    SetItems(Vec<SetItem>),
    Remove(RemoveItem),
    RemoveItems(Vec<RemoveItem>),
    Foreach {
        variable: String,
        expression: Expression,
        updates: Vec<RowUpdate>,
    },
    Merge(MergeStatement),
}

#[derive(Clone, Debug, PartialEq)]
pub struct LoadCsvClause {
    pub with_headers: bool,
    pub url: Expression,
    pub variable: String,
    pub field_terminator: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StartClause {
    pub variable: String,
    pub entity: StartEntity,
    pub lookup: StartLookup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartEntity {
    Node,
    Relationship,
}

#[derive(Clone, Debug, PartialEq)]
pub enum StartLookup {
    All,
    Ids(Vec<i64>),
    Unsupported(String),
}

#[derive(Clone, Debug, PartialEq)]
pub struct WhenBranch {
    pub predicate: Expression,
    pub query: Box<Query>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TransactionSubquery<Q = Box<Query>> {
    pub query: Q,
    pub imports: Option<Vec<String>>,
    pub concurrent: bool,
    pub batch_size: Option<u64>,
    pub batch_size_parameter: Option<String>,
    pub concurrency: Option<u64>,
    pub concurrency_parameter: Option<String>,
    pub on_error: Option<TransactionErrorMode>,
    pub status_variable: Option<String>,
    pub disjoint: Option<TransactionDisjoint>,
}

impl<Q> TransactionSubquery<Q> {
    pub(crate) fn map_query<P, E>(
        self,
        map: impl FnOnce(Q) -> std::result::Result<P, E>,
    ) -> std::result::Result<TransactionSubquery<P>, E> {
        Ok(TransactionSubquery {
            query: map(self.query)?,
            imports: self.imports,
            concurrent: self.concurrent,
            batch_size: self.batch_size,
            batch_size_parameter: self.batch_size_parameter,
            concurrency: self.concurrency,
            concurrency_parameter: self.concurrency_parameter,
            on_error: self.on_error,
            status_variable: self.status_variable,
            disjoint: self.disjoint,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum TransactionErrorMode {
    Fail,
    Continue,
    Break,
    Retry {
        seconds: Option<Expression>,
        fallback: TransactionErrorFallback,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionErrorFallback {
    Fail,
    Continue,
    Break,
}

#[derive(Clone, Debug, PartialEq)]
pub enum TransactionDisjoint {
    None,
    Auto,
    Expressions(Vec<Expression>),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueryOptions {
    pub cypher_version: Option<String>,
    pub explain: bool,
    pub profile: bool,
    pub periodic_commit: Option<PeriodicCommit>,
    pub settings: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeriodicCommit {
    pub limit: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ProcedureCall {
    pub name: String,
    pub arguments: Vec<Expression>,
    pub yields: Vec<ProcedureYield>,
    pub predicate: Option<Predicate>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcedureYield {
    pub field: String,
    pub alias: Option<String>,
}

impl ProcedureYield {
    pub fn binding(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.field)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct MatchClause {
    pub optional_match: bool,
    pub pattern: Pattern,
    pub patterns: Vec<Pattern>,
    pub predicate: Option<Predicate>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WithProjection {
    pub distinct: bool,
    pub projection: ReturnProjection,
    pub is_let: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UnwindClause {
    pub expression: Expression,
    pub variable: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CallSubquery {
    pub optional: bool,
    pub import_all: bool,
    pub imports: Vec<String>,
    pub query: Box<Query>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Pattern {
    pub repeatable: bool,
    pub variable: Option<String>,
    pub shortest_path: Option<ShortestPathMode>,
    pub start: NodePattern,
    pub chains: Vec<PatternChain>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShortestPathMode {
    Single,
    All,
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
    pub property_map: Option<Box<Expression>>,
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
    pub property_map: Option<Box<Expression>>,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GraphFunction {
    Id,
    ElementId,
    Properties,
    Keys,
    Labels,
    Length,
    Nodes,
    Relationships,
    StartNode,
    EndNode,
    Type,
}

impl GraphFunction {
    pub fn name(self) -> &'static str {
        match self {
            Self::Type => "type",
            Self::Id => "id",
            Self::ElementId => "elementId",
            Self::Properties => "properties",
            Self::Keys => "keys",
            Self::Labels => "labels",
            Self::Length => "length",
            Self::Nodes => "nodes",
            Self::Relationships => "relationships",
            Self::StartNode => "startNode",
            Self::EndNode => "endNode",
        }
    }
}

#[allow(clippy::enum_variant_names)]
#[derive(Clone, Debug, PartialEq)]
pub enum Expression {
    PropertyAccess(Box<Expression>, String),
    GraphFunction(GraphFunction, Box<Expression>),
    Literal(Value),
    Parameter(String),
    Operand(Operand),
    Add(Box<Expression>, Box<Expression>),
    Subtract(Box<Expression>, Box<Expression>),
    Multiply(Box<Expression>, Box<Expression>),
    Divide(Box<Expression>, Box<Expression>),
    Modulo(Box<Expression>, Box<Expression>),
    Power(Box<Expression>, Box<Expression>),
    List(Vec<Expression>),
    Map(BTreeMap<String, Expression>),
    MapProjection {
        variable: String,
        items: Vec<MapProjectionItem>,
    },
    MapProjectionExpression {
        base: Box<Expression>,
        items: Vec<MapProjectionItem>,
    },
    Coalesce(Vec<Expression>),
    ToLower(Box<Expression>),
    ToUpper(Box<Expression>),
    ToString(Box<Expression>),
    ToInteger(Box<Expression>),
    ToFloat(Box<Expression>),
    ToBoolean(Box<Expression>),
    ToStringOrNull(Box<Expression>),
    ToIntegerOrNull(Box<Expression>),
    ToFloatOrNull(Box<Expression>),
    ToBooleanOrNull(Box<Expression>),
    IsEmpty(Box<Expression>),
    Head(Box<Expression>),
    Last(Box<Expression>),
    Tail(Box<Expression>),
    Range {
        start: Box<Expression>,
        end: Box<Expression>,
        step: Option<Box<Expression>>,
    },
    ListIndex {
        value: Box<Expression>,
        index: Box<Expression>,
    },
    ListSlice {
        value: Box<Expression>,
        start: Option<Box<Expression>>,
        end: Option<Box<Expression>>,
    },
    Size(Box<Expression>),
    Substring {
        value: Box<Expression>,
        start: Box<Expression>,
        length: Option<Box<Expression>>,
    },
    Replace {
        value: Box<Expression>,
        search: Box<Expression>,
        replacement: Box<Expression>,
    },
    Trim {
        mode: TrimMode,
        expression: Box<Expression>,
    },
    Split {
        value: Box<Expression>,
        delimiter: Box<Expression>,
    },
    StringSlice {
        mode: StringSliceMode,
        value: Box<Expression>,
        length: Box<Expression>,
    },
    Reverse(Box<Expression>),
    Abs(Box<Expression>),
    Rounding {
        mode: RoundingMode,
        expression: Box<Expression>,
    },
    Sign(Box<Expression>),
    Sqrt(Box<Expression>),
    Round(Box<Expression>),
    Log(Box<Expression>),
    Log10(Box<Expression>),
    Exp(Box<Expression>),
    Pi,
    E,
    AngleConversion {
        mode: AngleConversionMode,
        expression: Box<Expression>,
    },
    Trigonometric {
        mode: TrigonometricMode,
        expression: Box<Expression>,
    },
    InverseTrigonometric {
        mode: InverseTrigonometricMode,
        expression: Box<Expression>,
    },
    Atan2 {
        y: Box<Expression>,
        x: Box<Expression>,
    },
    Haversin(Box<Expression>),
    ListPredicate {
        mode: ListPredicateMode,
        variable: String,
        list: Box<Expression>,
        predicate: Box<Predicate>,
    },
    ListComprehension {
        variable: String,
        list: Box<Expression>,
        predicate: Option<Box<Predicate>>,
        projection: Box<Expression>,
    },
    PatternComprehension {
        pattern: Pattern,
        predicate: Option<Box<Predicate>>,
        projection: Box<Expression>,
    },
    PatternExpression(Box<Pattern>),
    Reduce {
        accumulator: String,
        initial: Box<Expression>,
        variable: String,
        list: Box<Expression>,
        expression: Box<Expression>,
    },
    Case {
        alternatives: Vec<CaseAlternative>,
        else_expression: Box<Expression>,
    },
    SimpleCase {
        operand: Box<Expression>,
        alternatives: Vec<SimpleCaseAlternative>,
        else_expression: Box<Expression>,
    },
    Predicate(Box<Predicate>),
    CountSubquery(Box<Query>),
}

#[derive(Clone, Debug, PartialEq)]
pub enum MapProjectionItem {
    AllProperties,
    Property(String),
    Variable(String),
    Expression { key: String, expression: Expression },
}

#[derive(Clone, Debug, PartialEq)]
pub struct CaseAlternative {
    pub predicate: Predicate,
    pub expression: Expression,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SimpleCaseAlternative {
    pub value: Expression,
    pub expression: Expression,
}

#[derive(Clone, Debug, PartialEq)]
pub enum TrimMode {
    Both,
    Left,
    Right,
}

#[derive(Clone, Debug, PartialEq)]
pub enum StringSliceMode {
    Left,
    Right,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RoundingMode {
    Ceil,
    Floor,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListPredicateMode {
    All,
    Any,
    None,
    Single,
}

#[derive(Clone, Debug, PartialEq)]
pub enum AngleConversionMode {
    Degrees,
    Radians,
}

#[derive(Clone, Debug, PartialEq)]
pub enum TrigonometricMode {
    Sin,
    Cos,
    Tan,
    Cot,
}

#[derive(Clone, Debug, PartialEq)]
pub enum InverseTrigonometricMode {
    Acos,
    Asin,
    Atan,
}

#[allow(clippy::enum_variant_names)]
#[derive(Clone, Debug, PartialEq)]
pub enum Predicate {
    Comparison {
        left: Expression,
        operator: ComparisonOperator,
        right: Expression,
    },
    In {
        item: Expression,
        list: Expression,
    },
    StringMatch {
        left: Expression,
        operator: StringOperator,
        right: Expression,
    },
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
    Xor(Box<Predicate>, Box<Predicate>),
    Not(Box<Predicate>),
    Pattern(Pattern),
    IsNull(Expression),
    IsNotNull(Expression),
    LabelPredicate {
        expression: Expression,
        labels: Vec<String>,
    },
    Exists(Operand),
    ExistsSubquery(Box<Query>),
    Boolean(Expression),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Operand {
    Literal(Value),
    Parameter(String),
    Property {
        variable: String,
        key: String,
    },
    DynamicProperty {
        variable: String,
        key: Box<Expression>,
    },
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
    Regex,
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
    Id(String),
    StartNode(String),
    EndNode(String),
    Nodes(String),
    Relationships(String),
    Length(String),
    CountStar,
    CountDistinctStar,
    CountVariable(String),
    CountDistinctVariable(String),
    CountProperty { variable: String, key: String },
    CountDistinctProperty { variable: String, key: String },
    CountExpression(Expression),
    CountDistinctExpression(Expression),
    SumProperty { variable: String, key: String },
    AvgProperty { variable: String, key: String },
    MinProperty { variable: String, key: String },
    MaxProperty { variable: String, key: String },
    SumExpression(Expression),
    AvgExpression(Expression),
    SumDistinctExpression(Expression),
    AvgDistinctExpression(Expression),
    MinExpression(Expression),
    MaxExpression(Expression),
    MinDistinctExpression(Expression),
    MaxDistinctExpression(Expression),
    CollectVariable(String),
    CollectProperty { variable: String, key: String },
    CollectDistinctVariable(String),
    CollectDistinctProperty { variable: String, key: String },
    CollectExpression(Expression),
    CollectDistinctExpression(Expression),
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

#[derive(Clone, Debug, PartialEq)]
pub enum RowCount {
    Literal(i64),
    Parameter(String),
    Expression(Expression),
    InvalidLiteral(String),
}
