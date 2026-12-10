import Events from "#core/events";

export default class ClusterEvents {
    #cluster;
    #events;

    constructor ( cluster ) {
        this.#cluster = cluster;

        this.#events = new Events().link( this.#cluster.api, {
            "on": event => this.#createEventName( event ),
            "forwarder": ( event, data ) => {
                try {
                    if ( data[ 0 ] ) {
                        try {
                            data = JSON.parse( data[ 0 ] );
                        }
                        catch {
                            return;
                        }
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

    forward ( { name, data, users, includePublisher } ) {
        this.#cluster.api.voidCall( "events/forward", {
            "name": this.#createEventName( name ),
            "data": JSON.stringify( data ),
            users,
            includePublisher,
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
