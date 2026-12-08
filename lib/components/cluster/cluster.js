import Api from "#core/api";
import ServiceDiscovery from "#core/api/service-discovery";
import Events from "#core/events";
import SharedMutex from "#core/threads/shared-mutex";

const RESERVED = new Set( [ "connect", "disconnect" ] );

export default class Cluster {
    #app;
    #config;
    #api;
    #namespace;
    #sharedMutexesSet;
    #events = new Events();
    #serviceDiscovery;

    constructor ( app, config ) {
        this.#app = app;
        this.#config = config;
        this.#api = new Api( this.config.url );
        this.#namespace = this.#config.namespace || this.app.env.appName;

        // service discovery is required at install phase
        this.#serviceDiscovery = new ServiceDiscovery( this.#api, {
            "appName": this.#app.env.appName,
        } );

        this.#sharedMutexesSet = new SharedMutex.Set( this.#api, {
            "namespace": this.namespace,
        } );

        this.#events.link( this.#api, {
            "on": event => {
                if ( RESERVED.has( event ) ) {
                    return event;
                }
                else {
                    return `/forward/${ this.namespace }/${ event }`;
                }
            },
            "forwarder": ( event, args ) => {
                if ( RESERVED.has( event ) ) {
                    this.#events.emit( event, ...args );
                }
                else {
                    try {
                        let data;

                        if ( args[ 0 ] ) {
                            data = JSON.parse( args[ 0 ] );
                        }

                        if ( !Array.isArray( data ) ) data = [ data ];

                        this.#events.emit( event, ...data );
                    }
                    catch {}
                }
            },
        } );
    }

    // properties
    get app () {
        return this.#app;
    }

    get config () {
        return this.#config;
    }

    get api () {
        return this.#api;
    }

    get namespace () {
        return this.#namespace;
    }

    get isConnected () {
        return this.#api.isConnected;
    }

    get mutexes () {
        return this.#sharedMutexesSet;
    }

    get serviceDiscovery () {
        return this.#serviceDiscovery;
    }

    // public
    async waitConnect ( { signal } = {} ) {
        return this.#api.waitConnect( { signal } );
    }

    on ( event, listener ) {
        this.#events.on( event, listener );

        return this;
    }

    once ( event, listener ) {
        this.#events.once( event, listener );

        return this;
    }

    off ( event, listener ) {
        this.#events.off( event, listener );

        return this;
    }

    publish ( name, ...args ) {
        this.#api.publish( name, ...args );

        return this;
    }

    forward ( name, ...args ) {
        let users;

        if ( typeof name === "object" ) {
            ( { name, users, "data": args } = name );
        }

        if ( RESERVED.has( name ) ) return;

        this.#api.voidCall( "events/forward", this.namespace, {
            name,
            users,
            "data": JSON.stringify( args ),
        } );

        return this;
    }

    async getIpAddress () {
        return this.#api.call( "host/get-ip-address" );
    }
}
