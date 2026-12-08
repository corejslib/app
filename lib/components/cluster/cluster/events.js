import Events from "#core/events";

export default class ClusterEvents {
    #cluster;
    #events;

    constructor ( cluster ) {
        this.#cluster = cluster;

        this.#events = new Events().link( this.#cluster.api, {
            "on": event => this.#createEventName( event ),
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

        this.#cluster.api.voidCall( "events/forward", {
            "name": this.#createEventName( name ),
            "data": JSON.stringify( args ),
            users,
        } );

        return this;
    }

    // private
    #createEventName ( name ) {

        // name includes namespace
        if ( name.startsWith( "/" ) ) {
            return `/forward${ name }`;
        }

        // name without namespace
        else {
            return `/forward/${ this.namespace }/${ name }`;
        }
    }
}
