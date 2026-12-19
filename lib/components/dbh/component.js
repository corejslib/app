import sql from "#core/sql";

export default Super =>
    class extends Super {

        // protected
        async _checkEnabled () {
            return this.config.enabled;
        }

        async _install () {
            return sql.new( this.config.url, {
                ...this.config.options,
                "serviceDiscovery": this.app.cluster?.serviceDiscovery,
            } );
        }

        async _init ( { signal } = {} ) {
            console.log( "[dbh] Connecting to the database" );

            const isConnected = await this.instance.waitConnect( {
                signal,
            } );

            if ( !isConnected ) {
                return result( [ 500, "Connection to the database aborted" ] );
            }

            console.log( "[dbh] Database connected" );

            this.instance.on( "connect", () => console.info( "[dbh] Connected" ) );
            this.instance.on( "disconnect", () => console.warn( "[dbh] Disconnected" ) );

            return result( 200 );
        }

        async _start () {
            return this.instance.start();
        }

        async _destroy () {
            return this.instance.destroy();
        }
    };
