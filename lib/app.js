import "#core/result";
import "#core/destroy-controller";
import "#core/locale";
import Ajv from "#core/ajv";
import Cli from "#core/cli";
import { readConfig } from "#core/config";
import env from "#core/env";
import Events from "#core/events";
import externalResources from "#core/external-resources";
import Logger from "#core/logger";
import { mergeObjects } from "#core/utils";
import Components from "#lib/components";
import constants from "#lib/constants";
import Templates from "#lib/templates";

new Logger( {
    "colorMode": true,
    "enableLabels": true,
} ).installGlobalConsole();

export default class App {
    #environmentConfigName;
    #components;
    #events = new Events();
    #templates = new Templates( this );

    // static
    static async start () {
        const app = new this();

        await app.#start();

        return app;
    }

    // properties
    get location () {
        throw "App location getter is not defined";
    }

    get environmentConfigName () {
        return this.#environmentConfigName;
    }

    get components () {
        return this.#components;
    }

    get templates () {
        return this.#templates;
    }

    // public
    userIsRoot ( userId ) {
        return userId === constants.rootUserId;
    }

    emailIsLocal ( email ) {
        return email.endsWith( constants.localEmailTld );
    }

    on ( name, listener ) {
        this.#events.on( name, listener );

        return this;
    }

    once ( name, listener ) {
        this.#events.once( name, listener );

        return this;
    }

    off ( name, listener ) {
        this.#events.off( name, listener );

        return this;
    }

    publish ( name, ...data ) {
        let namespace;

        if ( typeof name === "object" ) {
            ( { name, data, namespace } = name );

            if ( !Array.isArray( data ) ) data = [ data ];

            if ( namespace && namespace === this.cluster?.namespace ) {
                namespace = undefined;
            }
        }

        // forward to the cluster
        if ( name.startsWith( "/" ) ) {
            this.cluster?.events.forward( {
                "name": namespace
                    ? `/${ namespace }/to-app${ name }`
                    : `to-app${ name }`,
                data,
            } );
        }

        // publish to the local listeners
        if ( !namespace ) {
            this.#events.emit( name, ...data );
        }

        return this;
    }

    publishToApi ( name, users, ...data ) {
        if ( !this.api && !this.cluster ) return this;

        let namespace, publisherId;

        if ( typeof name === "object" ) {
            ( { name, users, data, namespace, publisherId } = name );

            if ( !Array.isArray( data ) ) data = [ data ];

            if ( namespace && namespace === this.cluster?.namespace ) {
                namespace = undefined;
            }
        }

        if ( !Array.isArray( users ) ) users = [ users ];

        if ( name.startsWith( "/" ) ) {

            // forward to the cluster
            this.cluster?.events.forward( {
                "name": namespace
                    ? `/${ namespace }/to-api${ name }`
                    : `to-api${ name }`,
                users,
                data,
            } );

            name = name.slice( 1 );
        }

        // publish to the local api clients
        if ( !namespace ) {
            this.api?.publish( {
                "name": name,
                users,
                data,
                publisherId,
            } );
        }

        return this;
    }

    publishToRpc ( name, ...data ) {
        if ( !this.rpc && !this.cluster ) return this;

        let namespace, publisherId;

        if ( typeof name === "object" ) {
            ( { name, data, namespace, publisherId } = name );

            if ( !Array.isArray( data ) ) data = [ data ];

            if ( namespace && namespace === this.cluster?.namespace ) {
                namespace = undefined;
            }
        }

        if ( name.startsWith( "/" ) ) {

            // forward to the cluster
            this.cluster?.events.forward( {
                "name": namespace
                    ? `/${ namespace }/to-rpc${ name }`
                    : `to-rpc${ name }`,
                data,
            } );

            name = name.slice( 1 );
        }

        // publish to the local rpc clients
        if ( !namespace ) {
            this.rpc?.publish( {
                name,
                data,
                publisherId,
            } );
        }

        return this;
    }

    // protected
    async _cli ( config ) {
        return result( 200 );
    }

    // private
    async #start () {
        let res;

        const signal = process.destroyController.abortSignal;

        try {

            // create components
            this.#components = new Components( this.location, {
                "app": this,
            } );

            // load components config
            res = this.#components.loadConfig();
            if ( !res.ok ) throw res;

            // cli
            await this.#cli();

            // set mode from cli
            if ( process.cli.globalOptions.mode ) env.setMode( process.cli.globalOptions.mode );

            this.#environmentConfigName = process.cli.globalOptions.config;

            // load app env and public config
            const config = await env.loadEnv( {
                "name": this.#environmentConfigName,
            } );

            // cli config
            res = await this._cli( config );
            if ( !res.ok ) throw res;

            // validatee public config structure
            const appPublicConfigValidate = new Ajv().compile(
                await readConfig( "#resources/schemas/app-public-config.schema.yaml", {
                    "resolve": import.meta.url,
                } )
            );

            if ( !appPublicConfigValidate( config ) ) {
                throw result( [ 500, `Application public config is not valid:\n${ appPublicConfigValidate.errors }` ] );
            }

            // load components
            res = await this.#components.load( process.cli.globalOptions.environment );
            if ( !res.ok ) throw res;

            // create components
            res = await this.#components.create( config );
            if ( !res.ok ) throw res;

            // install components
            res = await this.#components.install( { signal } );
            if ( !res.ok ) throw res;

            // init app
            res = await this.#init();
            if ( !res.ok ) throw res;

            // configure components
            res = await this.#components.configure( { signal } );
            if ( !res.ok ) throw res;

            // add app templates
            if ( this.#components.config.templates ) {
                this.templates.add( this.#components.config.templates );
            }

            // init components
            res = await this.#components.init( { signal } );
            if ( !res.ok ) throw res;

            // after init components
            res = await this.#components.afterInit( { signal } );
            if ( !res.ok ) throw res;

            // start components
            res = await this.#components.start( { signal } );
            if ( !res.ok ) throw res;

            // after start components
            res = await this.#components.afterStart( { signal } );
            if ( !res.ok ) throw res;

            console.info( "Application started, pid:", process.pid );

            // start updating external resources
            externalResources.startUpdate();

            // handle process destroy
            process.destroyController.once( "destroy", this.#destroy.bind( this ) );
        }
        catch ( e ) {
            res = result.fromError( e );

            console.error( res + "" );

            await this.#destroy();

            process.destroy( {
                "code": 1,
            } );
        }
    }

    async #cli () {
        const cli = mergeObjects( {}, await readConfig( new URL( "cli.yaml", import.meta.url ) ), this.#components.config.cli );

        cli.title ||= env.package.name + " v" + env.package.version;

        if ( this.#components.config.environments ) {
            cli.globalOptions.environment.schema.enum = Object.keys( this.#components.config.environments );

            if ( this.#components.config.defaultEnvironmentName ) {
                cli.globalOptions.environment.default = this.#components.config.defaultEnvironmentName;
            }
        }
        else {
            delete cli.globalOptions?.environment;
        }

        await Cli.parse( cli );
    }

    async #init () {

        // link cluster events
        if ( this.cluster ) {
            this.#events.link( this.cluster.events, {
                "on": name => {
                    return name.startsWith( "/" )
                        ? "to-app" + name
                        : null;
                },
                "forwarder": ( name, args ) => this.#events.emit( name, ...args ),
            } );
        }

        return result( 200 );
    }

    async #destroy () {

        // destroy components
        await this.#components.destroy();
    }
}
