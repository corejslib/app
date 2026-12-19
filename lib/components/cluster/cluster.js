import Api from "#core/api";
import ServiceDiscovery from "#core/api/service-discovery";
import SharedMutex from "#core/threads/shared-mutex";
import ClusterEvents from "./cluster/events.js";

export default class Cluster {
    #app;
    #config;
    #api;
    #namespace;
    #sharedMutexesSet;
    #clusterEvents;
    #serviceDiscovery;

    constructor ( app, config ) {
        this.#app = app;
        this.#config = config;
        this.#api = new Api( this.config.url );
        this.#namespace = this.#config.namespace || this.app.env.appName;

        this.#clusterEvents = new ClusterEvents( this );

        // mutexes
        this.#sharedMutexesSet = new SharedMutex.Set( this.#api, {
            "namespace": this.namespace,
        } );

        // service discovery is required at install phase
        this.#serviceDiscovery = new ServiceDiscovery( this.#api, {
            "appName": this.#app.env.appName,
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

    get events () {
        return this.#clusterEvents;
    }

    get mutexes () {
        return this.#sharedMutexesSet;
    }

    get serviceDiscovery () {
        return this.#serviceDiscovery;
    }

    // public
    async init ( { signal } = {} ) {
        if ( !this.app.components.has( "clusterServer" ) ) {
            console.log( "[cluster] Connecting to the cluster" );

            const isConnected = await this.waitConnect( {
                signal,
            } );

            if ( !isConnected ) {
                return result( [ 500, "Connection to the cluster aborted" ] );
            }

            console.log( "[cluster] Cluster connected" );

            this.#api.on( "connect", () => console.info( "[cluster] Connected" ) );
            this.#api.on( "disconnect", () => console.warn( "[cluster] Disconnected" ) );
        }

        return result( 200 );
    }

    async waitConnect ( { signal } = {} ) {
        return this.#api.waitConnect( { signal } );
    }

    on ( event, listener ) {
        this.#api.on( event, listener );

        return this;
    }

    once ( event, listener ) {
        this.#api.once( event, listener );

        return this;
    }

    off ( event, listener ) {
        this.#api.off( event, listener );

        return this;
    }

    publish ( name, ...args ) {
        this.#api.publish( name, ...args );

        return this;
    }

    async getIpAddress () {
        return this.#api.call( "host/get-ip-address" );
    }
}
