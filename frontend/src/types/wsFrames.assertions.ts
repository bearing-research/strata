/**
 * Compile-time assertions about the generated WS payload types.
 *
 * Not a `.test.ts` file: `tsconfig.app.json` excludes those and `node --test`
 * strips types unchecked. Here `vue-tsc -b` (`npm run build`) enforces them.
 * Types only, so nothing reaches the bundle.
 */
import type { TypedWsMessage } from './notebook'
import type { ErrorPayload, CellStatusPayload, WsServerPayloadMap } from './ws-payloads.generated'

type Expect<T extends true> = T
type Equal<A, B> =
  (<G>() => G extends A ? 1 : 2) extends <G>() => G extends B ? 1 : 2 ? true : false

/** Narrowing a frame yields *that frame's* payload, not `unknown`. */
export type _PayloadNarrows = Expect<Equal<TypedWsMessage<'error'>['payload'], ErrorPayload>>
export type _PayloadNarrowsPerFrame = Expect<
  Equal<TypedWsMessage<'cell_status'>['payload'], CellStatusPayload>
>

/** The error codes stay a union, so a mistyped branch cannot compile. */
export type _CodeIsAUnion = Expect<
  Equal<
    ErrorPayload['code'],
    | 'ENVIRONMENT_BUSY'
    | 'notebook_busy'
    | 'cell_busy'
    | 'cell_locked'
    | 'read_only'
    | 'insufficient_scope'
    | 'widget_not_applied'
    | null
    | undefined
  >
>

/** A frame with no payload model (a client's, here) is not a key of the map. */
export type _UnmodelledFrameIsNotTyped = Expect<
  Equal<'cell_execute' extends keyof WsServerPayloadMap ? true : false, false>
>

/** Fields the wire always carries are not optional. */
export type _AlwaysPresentFieldIsRequired = Expect<Equal<ErrorPayload['error'], string>>
