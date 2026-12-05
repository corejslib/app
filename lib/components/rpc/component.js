import Rpc from "#lib/components/rpc/rpc";

export default Super =>
    class extends Super {

        // protected
        async _install () {
            return new Rpc( this.app, this.config );
        }

        async _configure () {
            const schema = this.components.getSchema( "rpc" );
            if ( !schema.ok ) return schema;

            return this.instance.configure( schema.data );
        }

        async _init () {
            return this.instance.init();
        }

        async _afterInit () {
            return this.instance.afterInit();
        }

        async _start () {
            return this.instance.start();
        }

        async _afterStart () {

            // register service discovery
            this.app.cluster?.serviceDiscovery.addService( "rpc", this.app.components.get( "privateHttpServer" ).port, {
                "pathname": this.config.frontend.location,
            } );

            return result( 200 );
        }

        async _destroy () {
            await this.instance.destroy();
        }
    };
