import HttpServer from "#core/http/server";
import Interval from "#core/interval";
import Mutex from "#core/threads/mutex";

export default class Healthcheck {
    #app;
    #config;
    #started;
    #checkHealthMutex = new Mutex();
    #result;
    #lastChecked;
    #server;
    #interval;

    constructor ( app, config ) {
        this.#app = app;
        this.#config = config;

        this.#interval = new Interval( this.#config.interval );
    }

    // properties
    get app () {
        return this.#app;
    }

    get config () {
        return this.#config;
    }

    // public
    async init () {
        if ( process.env.DOCKER_HEALTHCHECK_SOCKET ) {
            this.#server = new HttpServer().get( "/", async req => {
                req.end( await this.checkHealth() );
            } );

            const res = await this.#server.start( {
                "hostname": process.env.DOCKER_HEALTHCHECK_SOCKET,
            } );

            if ( res.ok ) {
                console.log( `[healthcheck] Listening at: ${ res.data.host }` );
            }
            else {
                console.error( `[healthcheck] Unable to listen at: ${ res.data.host }` );

                return res;
            }
        }

        return result( 200 );
    }

    async start () {
        this.#started = true;

        return result( 200 );
    }

    async stop () {
        this.#started = false;

        if ( this.#server ) {
            await this.#server.stop();
        }

        return result( 200 );
    }

    async checkHealth () {

        // disabled
        if ( !this.#config.enabled ) {
            this.#result ??= result( 200 );

            return this.#result;
        }

        // not started
        if ( !this.#started ) {
            return result( 503 );
        }

        if ( this.#result && this.#lastChecked && this.#lastChecked + this.#interval.toMilliseconds().rounded.number > Date.now() ) return this.#result;

        if ( !this.#checkHealthMutex.tryLock() ) return this.#checkHealthMutex.wait();

        var res = result( 200 );

        // check components
        for ( const component of this.app.components ) {
            res = await component.checkHealth();

            if ( !res.ok ) break;
        }

        this.#result = res;
        this.#lastChecked = Date.now();

        this.#checkHealthMutex.unlock( res );

        return res;
    }
}
