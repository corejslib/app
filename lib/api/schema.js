import { readConfigSync } from "#core/config";
import { globSync } from "#core/fs";
import GlobPatterns from "#core/glob/patterns";
import { validatePath } from "#core/validate";
import Module from "#lib/api/schema/module";
import { schemaValidator } from "#lib/api/schema/validator";

export default class ApiSchema {
    #api;
    #type;
    #emits = new GlobPatterns();
    #modules = {};
    #methods = {};
    #aclResolvers = {};
    #maxAttachmentContentLength = 0;
    #json;

    constructor ( type ) {
        this.#type = type;
    }

    // properties
    get api () {
        return this.#api;
    }

    get type () {
        return this.#type;
    }

    get modules () {
        return this.#modules;
    }

    get methods () {
        return this.#methods;
    }

    get aclResolvers () {
        return this.#aclResolvers;
    }

    get maxAttachmentContentLength () {
        return this.#maxAttachmentContentLength;
    }

    // public
    loadApiSchema ( locations ) {
        for ( const location of locations ) {
            const files = globSync( "**/*.yaml", { "cwd": location, "directories": false } );

            for ( const file of files ) {

                // index
                if ( /^v\d+\.yaml$/v.test( file ) ) {
                    const index = readConfigSync( location + "/" + file );

                    if ( !schemaValidator.validate( "index", index ) ) {
                        return result( [ 500, `API index "${ file }" is not valid, inspect errors below:\n${ schemaValidator.errors }` ] );
                    }

                    if ( index.emits ) {
                        for ( const name of index.emits ) this.#emits.add( name );
                    }
                }

                // module
                else {
                    const id = "/" + file.replace( ".yaml", "" );

                    // check module id kebab case
                    if (
                        !validatePath( id, {
                            "absolute": true,
                            "format": "kebab-case",
                        } )
                    ) {
                        return result( [ 500, `API module id "${ id }" must be in the kebab-case` ] );
                    }

                    this.#modules[ id ] ??= new Module( this, id );

                    const res = this.#modules[ id ].addLocation( location );

                    if ( !res.ok ) return res;
                }
            }
        }

        for ( const module of Object.values( this.#modules ) ) {

            // emits
            for ( const name of module.emits ) this.#emits.add( name );

            // acl resolvers
            for ( const [ aclResolver, query ] of Object.entries( module.aclResolvers ) ) {
                if ( aclResolver in this.#aclResolvers ) return result( [ 500, `ACL resolver "${ aclResolver }" is already defined` ] );

                this.#aclResolvers[ aclResolver ] = query;
            }

            // methods
            for ( const method of Object.values( module.methods ) ) {
                this.#methods[ method.id ] = method;

                if ( this.#maxAttachmentContentLength < method.maxAttachmentContentLength ) {
                    this.#maxAttachmentContentLength = method.maxAttachmentContentLength;
                }
            }
        }

        return result( 200 );
    }

    async loadApiModules ( api ) {
        this.#api = api;

        for ( const module of Object.values( this.#modules ) ) {
            const res = await module.loadApiModules( api );

            if ( !res.ok ) return res;
        }

        return result( 200 );
    }

    async initApiModules () {
        let res;

        for ( const module of Object.values( this.#modules ) ) {
            try {
                res = result.try( await module.instance.init() );
            }
            catch ( e ) {
                console.error( "Failed to init API module:", e );

                res = result.fromError( e );
            }

            if ( !res.ok ) return res;
        }

        return result( 200 );
    }

    async startApiModules () {
        let res;

        for ( const module of Object.values( this.#modules ) ) {
            try {
                res = result.try( await module.instance.start() );
            }
            catch ( e ) {
                console.error( "Failed to start API module:", e );

                res = result.fromError( e );
            }

            if ( !res.ok ) return res;
        }

        return result( 200 );
    }

    async generate ( options ) {
        const Generator = await import( "./schema/generator.js" ),
            generator = new Generator.default( this, options );

        return generator.start();
    }

    isEventValid ( name ) {
        return this.#emits.test( name );
    }

    getVersion () {
        return {
            "appName": this.#api.app.env.appName,
            "buildVersion": this.#api.app.env.buildVersion,
            "configurationName": this.#api.app.env.configurationName,
            "environmentMode": this.#api.app.env.mode,
            "instanceId": this.#api.app.env.instanceId,
            "clusterNamespace": this.#api.app.cluster?.namespace,
            "apiType": this.#api.isApi
                ? "api"
                : "rpc",
        };
    }

    toJSON () {
        if ( !this.#json ) {
            this.#json = {
                "emits": this.#emits,
                "versions": {},
            };

            for ( const module of Object.values( this.#modules ) ) {
                this.#json.versions[ module.version ] ??= {};

                this.#json.versions[ module.version ][ module.name ] = module;
            }
        }

        return this.#json;
    }
}
