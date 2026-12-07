import DigitalSize from "#core/digital-size";
import Server from "#core/http/server";

export default Super =>
    class extends Super {
        #port;

        // properties
        get port () {
            return this.#port;
        }

        // protected
        async _install () {
            return new Server( {
                "setRealIpFrom": this.config.setRealIpFrom,
                "realIpHeader": this.config.realIpHeader,
                "httpCompress": typeof this.config.httpCompress === "boolean"
                    ? this.config.httpCompress
                    : new DigitalSize( this.config.httpCompress ).bytes,
                "webSocketCompress": typeof this.config.webSocketCompress === "boolean"
                    ? this.config.webSocketCompress
                    : new DigitalSize( this.config.webSocketCompress ).bytes,
            } );
        }

        async _start () {

            // start instance
            const res = await this.instance.start( {
                "address": this.config.address,
                "port": this.config.port,
                "exclusive": this.config.exclusive,
            } );

            if ( res.ok ) {
                this.#port = res.data.port;
            }
            else {
                console.error( `[public-http-server] Public HTTP server unable bind to the port: ${ this.config.port }` );

                return res;
            }

            console.info( `[public-http-server] Listening at: ${ this.config.address }:${ this.#port }` );

            return result( 200 );
        }

        async _afterStart () {

            // register service discovery
            this.app.cluster?.serviceDiscovery.addService( "public-http-server", this.port );

            // configure upstream nginx
            if ( this.config.nginx.enabled && this.app.nginxUpstream ) {
                await this.app.nginxUpstream.addProxy( "public-http-server", {
                    "upstreamPort": this.#port,
                    "serverNames": this.config.nginx.serverNames,
                    "servers": [
                        {
                            ...this.config.nginx.server,
                            "port": this.config.nginx.port,
                            "type": "http",
                        },
                        {
                            ...this.config.nginx.server,
                            "port": 443,
                            "type": "http",
                            "useTls": true,
                        },
                    ],
                } );
            }

            return result( 200 );
        }

        async _destroy () {
            return this.instance.stop();
        }
    };
