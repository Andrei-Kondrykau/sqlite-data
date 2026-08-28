import Combine
import DependenciesTestSupport
import Foundation
import SQLiteData
import Testing

// Thrust fork (wave 5): `FetchKey.subscribe` drops re-emissions whose value
// equals the previously delivered one. ValueObservation's region tracking
// fires on ANY write to a tracked table — without deduplication a write that
// does not change a query's result still publishes through `@Shared` and
// re-renders every SwiftUI subscriber of the key.
@Suite(.dependency(\.defaultDatabase, try .database()))
struct FetchDeduplicationTests {
  @Dependency(\.defaultDatabase) var database

  /// A write to a tracked table that does NOT change the query's result must
  /// not re-emit; a write that DOES change it must.
  @Test func unchangedResultIsNotReemitted() async throws {
    try await database.write { db in
      try Record.insert { Record.Draft(value: 1) }.execute(db)
    }

    @FetchAll(Record.where { $0.value.eq(1) }) var matching: [Record]
    try await $matching.load()
    #expect(matching.count == 1)

    let emissions = LockIsolated(0)
    let cancellable = $matching.publisher.sink { _ in
      emissions.withValue { $0 += 1 }
    }
    defer { cancellable.cancel() }
    // Absorb any replay the publisher performs on subscription.
    try await Task.sleep(for: .milliseconds(300))
    let baseline = emissions.value

    // Touches the tracked table but leaves the query result identical.
    for _ in 1...3 {
      try await database.write { db in
        try Record.insert { Record.Draft(value: 99) }.execute(db)
      }
    }
    try await Task.sleep(for: .seconds(1))
    let afterNoOps = emissions.value - baseline

    // Changes the result — must come through.
    try await database.write { db in
      try Record.insert { Record.Draft(value: 1) }.execute(db)
    }
    try await Task.sleep(for: .seconds(1))

    #expect(afterNoOps == 0, "no-op writes must not re-emit an unchanged result")
    #expect(emissions.value > afterNoOps, "a real change must still emit")
    try await $matching.load()
    #expect(matching.count == 2)
  }

  /// Distinct values keep flowing — dedup only collapses adjacent equals.
  @Test func changedResultsAllArrive() async throws {
    @FetchAll(Record.order(by: \.id)) var records: [Record]
    try await $records.load()
    #expect(records.isEmpty)

    for value in 1...3 {
      try await database.write { db in
        try Record.insert { Record.Draft(value: value) }.execute(db)
      }
    }
    try await $records.load()
    #expect(records.map(\.value) == [1, 2, 3])
  }
}

@Table
private struct Record: Equatable {
  let id: Int
  var value: Int
}
extension DatabaseWriter where Self == DatabaseQueue {
  fileprivate static func database() throws -> DatabaseQueue {
    let database = try DatabaseQueue()
    try database.write { db in
      try #sql(
        """
        CREATE TABLE "records" (
          "id" INTEGER PRIMARY KEY AUTOINCREMENT,
          "value" INTEGER NOT NULL
        )
        """
      )
      .execute(db)
    }
    return database
  }
}
