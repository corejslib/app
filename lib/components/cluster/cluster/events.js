import Events from "#core/events";

export default class ClusterEvents {
    #cluster;
    #events;

    constructor ( cluster ) {
        this.#cluster = cluster;

        this.#events = new Events().link( this.#cluster.api, {
            "on": event => {
                if ( event.startsWith( "/" ) ) {
                    return `/forwrad${ event }`;
                }
                else {
                    return `/forwrad/${ this.namespace }/${ event }`;
                }
            },
            "forwarder": ( event, args ) => {
                try {
                    let data;

                    if ( args[ 0 ] ) {
                        data = JSON.parse( args[ 0 ] );
                    }

                    if ( !Array.isArray( data ) ) data = [ data ];

                    this.#events.emit( event, ...data );
                }
                catch {}
            },
        } );
    }

    // properties
    get namespace () {
        return this.#cluster.namespace;
    }

    // public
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

    forward ( name, ...args ) {
        let users;

        if ( typeof name === "object" ) {
            ( { name, users, "data": args } = name );
        }

        // name includes namespace
        if ( name.startsWith( "/" ) ) {
            name = name.slice( 1 );
        }

        // name without namespace
        else {
            name = `${ this.namespace }/${ name }`;
        }

        this.#cluster.api.voidCall( "events/forward", {
            name,
            users,
            "data": JSON.stringify( args ),
        } );

        return this;
    }
}
