import { Namespace } from "./namespace";
import type { ExtendedError } from "./namespace";
import type { Socket } from "./socket";
import type { Server, RemoteSocket } from "./index";
import type {
  EventParams,
  EventsMap,
  DefaultEventsMap,
  EventNamesWithoutAck,
} from "./typed-events";
import { Adapter } from "socket.io-adapter";
import type { BroadcastOptions } from "socket.io-adapter";
import debugModule from "debug";

const debug = debugModule("socket.io:parent-namespace");

/**
 * A parent namespace is a special {@link Namespace} that holds a list of child namespaces which were created either
 * with a regular expression or with a function.
 *
 * @example
 * const parentNamespace = io.of(/\/dynamic-\d+/);
 *
 * parentNamespace.on("connection", (socket) => {
 *   const childNamespace = socket.nsp;
 * }
 *
 * // will reach all the clients that are in one of the child namespaces, like "/dynamic-101"
 * parentNamespace.emit("hello", "world");
 *
 */
export class ParentNamespace<
  ListenEvents extends EventsMap = DefaultEventsMap,
  EmitEvents extends EventsMap = ListenEvents,
  ServerSideEvents extends EventsMap = DefaultEventsMap,
  SocketData = any,
> extends Namespace<ListenEvents, EmitEvents, ServerSideEvents, SocketData> {
  private static count: number = 0;
  /** @private */
  readonly children: Set<
    Namespace<ListenEvents, EmitEvents, ServerSideEvents, SocketData>
  > = new Set();

  constructor(
    server: Server<ListenEvents, EmitEvents, ServerSideEvents, SocketData>,
  ) {
    super(server, "/_" + ParentNamespace.count++);
  }

  /**
   * @private
   */
  _initAdapter(): void {
    this.adapter = new ParentBroadcastAdapter(this);
  }

  public use(
    fn: (
      socket: Socket<ListenEvents, EmitEvents, ServerSideEvents, SocketData>,
      next: (err?: ExtendedError) => void,
    ) => void,
  ): this {
    super.use(fn);
    for (const child of this.children) {
      child.use(fn);
    }
    return this;
  }

  public emit<Ev extends EventNamesWithoutAck<EmitEvents>>(
    ev: Ev,
    ...args: EventParams<EmitEvents, Ev>
  ): boolean {
    this.children.forEach((nsp) => {
      nsp.emit(ev, ...args);
    });

    return true;
  }

  createChild(
    name: string,
  ): Namespace<ListenEvents, EmitEvents, ServerSideEvents, SocketData> {
    debug("creating child namespace %s", name);
    const namespace = new Namespace(this.server, name);
    this._adoptChild(namespace);
    this.server._attachSharedRegexParents(namespace, name, this);

    if (this.server._opts.cleanupEmptyChildNamespaces) {
      const remove = namespace._remove;

      namespace._remove = (socket) => {
        remove.call(namespace, socket);
        this.server._maybeCleanupChildNamespace(namespace);
      };
    }

    this.server._nsps.set(name, namespace);

    // @ts-ignore
    this.server.sockets.emitReserved("new_namespace", namespace);

    return namespace;
  }

  /**
   * Links an existing concrete namespace to this parent and inherits the
   * middleware and connection listeners registered on the parent.
   *
   * @private
   */
  _adoptChild(
    namespace: Namespace<
      ListenEvents,
      EmitEvents,
      ServerSideEvents,
      SocketData
    >,
  ): void {
    this.children.add(namespace);
    namespace._parentNamespaces.add(this);
    this["_fns"].forEach((fn) => namespace.use(fn));
    this.listeners("connect").forEach((listener) =>
      namespace.on("connect", listener),
    );
    this.listeners("connection").forEach((listener) =>
      namespace.on("connection", listener),
    );
  }

  fetchSockets(): Promise<RemoteSocket<EmitEvents, SocketData>[]> {
    // note: we could make the fetchSockets() method work for dynamic namespaces created with a regex (by sending the
    // regex to the other Socket.IO servers, and returning the sockets of each matching namespace for example), but
    // the behavior for namespaces created with a function is less clear
    // note²: we cannot loop over each children namespace, because with multiple Socket.IO servers, a given namespace
    // may exist on one node but not exist on another (since it is created upon client connection)
    throw new Error("fetchSockets() is not supported on parent namespaces");
  }
}

/**
 * A dummy adapter that only supports broadcasting to child (concrete) namespaces.
 * @private file
 */
class ParentBroadcastAdapter extends Adapter {
  broadcast(packet: any, opts: BroadcastOptions) {
    this.nsp.children.forEach((nsp) => {
      nsp.adapter.broadcast(packet, opts);
    });
  }
}
