import Dependencies
import Dispatch
import Foundation
import GRDB
import Sharing

#if canImport(Combine)
  @preconcurrency import Combine
#endif

extension SharedReaderKey {
  static func fetch<Value>(
    _ request: some FetchKeyRequest<Value>,
    database: (any DatabaseReader)? = nil
  ) -> Self
  where Self == FetchKey<Value> {
    FetchKey(request: request, database: database, scheduler: nil)
  }

  static func fetch<Records: RangeReplaceableCollection>(
    _ request: some FetchKeyRequest<Records>,
    database: (any DatabaseReader)? = nil
  ) -> Self
  where Self == FetchKey<Records>.Default {
    Self[.fetch(request, database: database), default: Value()]
  }
}

extension SharedReaderKey {
  static func fetch<Value>(
    _ request: some FetchKeyRequest<Value>,
    database: (any DatabaseReader)? = nil,
    scheduler: some ValueObservationScheduler & Hashable
  ) -> Self
  where Self == FetchKey<Value> {
    FetchKey(request: request, database: database, scheduler: scheduler)
  }

  static func fetch<Records: RangeReplaceableCollection>(
    _ request: some FetchKeyRequest<Records>,
    database: (any DatabaseReader)? = nil,
    scheduler: some ValueObservationScheduler & Hashable
  ) -> Self
  where Self == FetchKey<Records>.Default {
    Self[.fetch(request, database: database, scheduler: scheduler), default: Value()]
  }
}

struct FetchKey<Value: Sendable>: SharedReaderKey {
  let database: any DatabaseReader
  let request: any FetchKeyRequest<Value>
  let scheduler: (any ValueObservationScheduler & Hashable)?
  #if DEBUG
    let isDefaultDatabase: Bool
  #endif
  @Dependency(\.self) var dependencies

  public typealias ID = FetchKeyID

  public var id: ID {
    ID(database: database, request: request, scheduler: scheduler)
  }

  init(
    request: some FetchKeyRequest<Value>,
    database: (any DatabaseReader)? = nil,
    scheduler: (any ValueObservationScheduler & Hashable)?
  ) {
    @Dependency(\.defaultDatabase) var defaultDatabase
    self.scheduler = scheduler
    self.database = database ?? defaultDatabase
    self.request = request
    #if DEBUG
      self.isDefaultDatabase = self.database.configuration.label == .defaultDatabaseLabel
    #endif
  }

  public func load(context: LoadContext<Value>, continuation: LoadContinuation<Value>) {
    #if DEBUG
      guard !isDefaultDatabase else {
        continuation.resumeReturningInitialValue()
        return
      }
    #endif
    guard case .userInitiated = context else {
      continuation.resumeReturningInitialValue()
      return
    }
    let scheduler: any ValueObservationScheduler = scheduler ?? ImmediateScheduler()
    withEscapedDependencies { dependencies in
      database.asyncRead { dbResult in
        let result = dbResult.flatMap { db in
          Result {
            try dependencies.yield {
              try request.fetch(db)
            }
          }
        }
        scheduler.schedule {
          switch result {
          case .success(let value):
            continuation.resume(returning: value)
          case .failure(let error):
            continuation.resume(throwing: error)
          }
        }
      }
    }
  }

  public func subscribe(
    context: LoadContext<Value>, subscriber: SharedSubscriber<Value>
  ) -> SharedSubscription {
    #if DEBUG
      guard !isDefaultDatabase else {
        return SharedSubscription {}
      }
    #endif
    let observation = withEscapedDependencies { dependencies in
      ValueObservation.tracking { db in
        dependencies.yield {
          Result { try request.fetch(db) }
        }
      }
    }

    // ValueObservation's region tracking fires on ANY write to a tracked
    // table, even when this request's result is byte-identical — every such
    // no-op emission publishes through `@Shared`, invalidates every SwiftUI
    // view holding this key, and re-runs their bodies on the main thread.
    // Skip re-emissions equal to the previously delivered value. The
    // comparison runs where GRDB delivers (its reducing queue, off-main) for
    // `Value`s that are `Equatable`; non-`Equatable` values pass through
    // unchanged. The first emission always passes (`last` starts nil), and an
    // error resets the memo so a recovery value is always re-delivered.
    let dedup = DeduplicatingYield(subscriber: subscriber)

    let scheduler: any ValueObservationScheduler = scheduler ?? ImmediateScheduler()
    #if canImport(Combine)
      let dropFirst =
        switch context {
        case .initialValue: false
        case .userInitiated: true
        }
      let cancellable = observation.publisher(in: database, scheduling: scheduler)
        .dropFirst(dropFirst ? 1 : 0)
        .sink { completion in
          switch completion {
          case .failure(let error):
            dedup.yield(throwing: error)
          case .finished:
            break
          }
        } receiveValue: { newValue in
          switch newValue {
          case .success(let value):
            dedup.yield(value)
          case .failure(let error):
            dedup.yield(throwing: error)
          }
        }
      return SharedSubscription {
        cancellable.cancel()
      }
    #else
      let cancellable = observation.start(in: database, scheduling: scheduler) { error in
        dedup.yield(throwing: error)
      } onChange: { newValue in
        switch newValue {
        case .success(let value):
          dedup.yield(value)
        case .failure(let error):
          dedup.yield(throwing: error)
        }
      }
      return SharedSubscription {
        cancellable.cancel()
      }
    #endif
  }

  /// Serializes value delivery behind a lock and drops emissions equal to the
  /// last delivered value. See the comment at the use site in `subscribe`.
  private final class DeduplicatingYield: @unchecked Sendable {
    private let subscriber: SharedSubscriber<Value>
    private let lock = NSLock()
    private var last: Value?

    init(subscriber: SharedSubscriber<Value>) {
      self.subscriber = subscriber
    }

    func yield(_ value: Value) {
      lock.lock()
      if let last, isEqual(last, value) {
        lock.unlock()
        return
      }
      last = value
      lock.unlock()
      subscriber.yield(value)
    }

    func yield(throwing error: any Error) {
      lock.lock()
      last = nil
      lock.unlock()
      subscriber.yield(throwing: error)
    }

    private func isEqual(_ lhs: Value, _ rhs: Value) -> Bool {
      guard let lhs = lhs as? any Equatable else { return false }
      return lhs.isEqual(to: rhs)
    }
  }
}

struct FetchKeyID: Hashable {
  fileprivate let databaseID: ObjectIdentifier
  fileprivate let request: AnyHashableSendable
  fileprivate let requestTypeID: ObjectIdentifier
  fileprivate let scheduler: AnyHashableSendable?

  fileprivate init(
    database: any DatabaseReader,
    request: some FetchKeyRequest,
    scheduler: (any ValueObservationScheduler & Hashable)?
  ) {
    self.databaseID = ObjectIdentifier(database)
    self.request = AnyHashableSendable(request)
    self.requestTypeID = ObjectIdentifier(type(of: request))
    self.scheduler = scheduler.map { AnyHashableSendable($0) }
  }
}

public struct NotFound: Error {
  public init() {}
}

extension Equatable {
  /// Opens the existential so `any Equatable` values can be compared against
  /// an untyped counterpart (used by `FetchKey.DeduplicatingYield`).
  fileprivate func isEqual(to other: Any) -> Bool {
    guard let other = other as? Self else { return false }
    return self == other
  }
}

private struct ImmediateScheduler: ValueObservationScheduler, Hashable {
  func immediateInitialValue() -> Bool { true }
  func schedule(_ action: @escaping @Sendable () -> Void) {
    action()
  }
}
