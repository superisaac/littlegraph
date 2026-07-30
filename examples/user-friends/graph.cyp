:begin

CREATE (:User {id: 'alice', name: 'Alice', age: 30, city: 'Shanghai'});
CREATE (:User {id: 'bob', name: 'Bob', age: 28, city: 'Beijing'});
CREATE (:User {id: 'carol', name: 'Carol', age: 32, city: 'Shenzhen'});
CREATE (:User {id: 'dave', name: 'Dave', age: 26, city: 'Hangzhou'});

MATCH (a:User {id: 'alice'}), (b:User {id: 'bob'}) CREATE (a)-[:FRIEND {since: 2020}]->(b);
MATCH (a:User {id: 'alice'}), (c:User {id: 'carol'}) CREATE (a)-[:FRIEND {since: 2021}]->(c);
MATCH (b:User {id: 'bob'}), (d:User {id: 'dave'}) CREATE (b)-[:FRIEND {since: 2022}]->(d);
MATCH (c:User {id: 'carol'}), (d:User {id: 'dave'}) CREATE (c)-[:FRIEND {since: 2023}]->(d);

:commit
