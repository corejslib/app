import DigitalSize from "#core/digital-size";
import HttpServer from "#core/http/server";

export default Super =>
    class extends Super {
        #port;

        // properties
        get port () {
            return this.#port;
        }

        // protected
        async _install () {
            return new HttpServer( {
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
                console.error( `[public-http-server] Unable to listen at: ${ res.data.host }` );

                return res;
            }

            console.log( `[public-http-server] Listening at: ${ res.data.host }` );

            return result( 200 );
        }

        async _afterStart () {
            const metadata = {};

            if ( this.config.proxy.enabled ) {
                metadata.proxy = {
                    "upstreamPort": this.#port,
                    "serverNames": this.config.proxy.serverNames,
                    "servers": [
                        {
                            ...this.config.proxy.server,
                            "port": this.config.proxy.port,
                            "type": "http",
                        },
                        {
                            ...this.config.proxy.server,
                            "port": 443,
                            "type": "http",
                            "useTls": true,
                        },
                    ],
                };
            }

            // register service discovery
            this.app.cluster?.serviceDiscovery.addService( "public-http-server", this.port, {
                metadata,
            } );

            return result( 200 );
        }

        async _destroy () {
            return this.instance.stop();
        }
    };
