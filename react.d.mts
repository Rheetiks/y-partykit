import * as Y from 'yjs';
import YPartyKitProvider from './provider.mjs';
import 'lib0/decoding';
import 'lib0/encoding';
import 'lib0/observable';
import 'y-protocols/awareness';

type UseYPartyKitProviderOptions = {
    host?: string | undefined;
    room: string;
    party?: string;
    doc?: Y.Doc;
    options?: ConstructorParameters<typeof YPartyKitProvider>[3];
};
declare function useYProvider(yProviderOptions: UseYPartyKitProviderOptions): YPartyKitProvider;

export { useYProvider as default };
