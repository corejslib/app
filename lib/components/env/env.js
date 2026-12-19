import fs from "node:fs";
import path from "node:path";
import env from "#core/env";
import { TmpFile } from "#core/tmp";
import Uuid from "#core/uuid";

const BUILD_VERSION = await env.getBuildVersion();

export default class Env {
    #app;
    #config;
    #dataDir;
    #tmpDir;
    #unixSocketsDir;
    #instanceId;

    constructor ( app, config ) {
        this.#app = app;
        this.#config = config;

        TmpFile.setDefaultTmpDir( this.tmpDir );
    }

    // properties
    get appName () {
        return this.#config.appName;
    }

    get configurationName () {
        return this.#app.components.configurationName;
    }

    get environmentConfigName () {
        return this.#app.environmentConfigName;
    }

    get mode () {
        return env.mode;
    }

    get isProduction () {
        return env.isProduction;
    }

    get isDevelopment () {
        return env.isDevelopment;
    }

    get instanceId () {
        if ( !this.#instanceId ) {
            const instanceIdPath = path.posix.join( this.dataDir, ".instance-id" );

            if ( fs.existsSync( instanceIdPath ) ) {
                this.#instanceId = fs.readFileSync( instanceIdPath, "utf8" );
            }

            if ( !this.#instanceId ) {
                this.#instanceId = Uuid.v4();

                fs.writeFileSync( instanceIdPath, this.#instanceId );
            }
        }

        return this.#instanceId;
    }

    get buildVersion () {
        return BUILD_VERSION;
    }

    get rootDir () {
        return env.rootDir;
    }

    get dataDir () {
        if ( !this.#dataDir ) {
            this.#dataDir = path.posix.join( env.rootDir, "data" );

            fs.mkdirSync( this.#dataDir, { "recursive": true } );
        }

        return this.#dataDir;
    }

    get tmpDir () {
        if ( !this.#tmpDir ) {
            if ( this.#config.shareTmpDir ) {
                this.#tmpDir = path.posix.join( this.dataDir, ".tmp" );
            }
            else {
                this.#tmpDir = path.posix.join( TmpFile.defaultTmpDir, this.instanceId );
            }

            fs.rmSync( this.#tmpDir, { "recursive": true, "force": true } );

            fs.mkdirSync( this.#tmpDir, { "recursive": true } );
        }

        return this.#tmpDir;
    }

    get unixSocketsDir () {
        if ( !this.#unixSocketsDir ) {
            this.#unixSocketsDir = "/var/run/" + this.instanceId;

            fs.rmSync( this.#unixSocketsDir, { "recursive": true, "force": true } );

            fs.mkdirSync( this.#unixSocketsDir, { "recursive": true } );
        }

        return this.#unixSocketsDir;
    }

    get packageName () {
        return env.package.name;
    }

    get packageVersion () {
        return env.package.version;
    }

    // public
    async init () {
        console.info( `Application: ${ this.appName }, ${ this.buildVersion }` );
        console.info( `Configuration name: ${ this.configurationName }, mode: ${ this.mode }, config name: ${ this.environmentConfigName || "-" }` );
        console.info( `Instance id: ${ this.instanceId }, cluster namespace: ${ this.#app.cluster?.namespace || "-" }` );

        return result( 200 );
    }

    async createDataDir ( dataDirPath ) {
        dataDirPath = path.posix.join( this.dataDir, dataDirPath );

        await fs.promises.mkdir( dataDirPath, {
            "recursive": true,
        } );

        return dataDirPath;
    }
}
