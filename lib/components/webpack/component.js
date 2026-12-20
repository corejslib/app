import path from "node:path";
import { fileURLToPath } from "node:url";
import File from "#core/file";
import { pathExists } from "#core/fs";
import Message from "#core/message";

export default Super =>
    class extends Super {

        // protected
        async _checkEnabled () {
            return !!this.config.locations;
        }

        async _init () {
            for ( let [ location, directory ] of Object.entries( this.config.locations ) ) {
                location = path.posix.join( "/", location, "/" );
                directory = path.posix.join( path.dirname( fileURLToPath( this.app.location ) ), directory );

                const existsCache = new Set(),
                    indexPath = path.posix.join( directory, "index.html" );

                this.app.publicHttpServer.get( `${ location }*`, async req => {
                    let filePath = req.path.slice( location.length );

                    if ( !filePath ) filePath = "index.html";

                    const isIndex = filePath === "index.html";

                    let exists;

                    if ( isIndex ) {
                        filePath = indexPath;
                        exists = true;
                    }
                    else {
                        filePath = path.posix.join( directory, filePath );

                        if ( existsCache.has( filePath ) ) {
                            exists = true;
                        }
                        else {
                            exists = await pathExists( filePath );

                            if ( exists ) existsCache.add( filePath );
                        }
                    }

                    let message;

                    // static file exists
                    if ( exists ) {

                        // XXX
                        // index.html or file from the root directory
                        if ( isIndex ) {
                            message = new Message( {
                                "headers": {

                                    // must revalidate
                                    "cache-control": "public, max-age=1",
                                    "content-disposition": "inline",
                                },
                                "body": new File( {
                                    "path": filePath,
                                } ),
                            } );
                        }
                        else {
                            message = new Message( {
                                "headers": {

                                    // cache forever
                                    "cache-control": "public, max-age=30672000",
                                    "content-disposition": "inline",
                                },
                                "body": new File( {
                                    "path": filePath,
                                } ),
                            } );
                        }
                    }
                    else {
                        if ( this.config.webHistoryRouter && req.headers.accept.contentTypes.has( "text/html" ) ) {

                            // return index.html
                            message = new Message( {
                                "headers": {

                                    // must revalidate
                                    "cache-control": "public, max-age=1",
                                    "content-disposition": "inline",
                                },
                                "body": new File( {
                                    "path": indexPath,
                                } ),
                            } );
                        }
                        else {
                            return req.end( 404 );
                        }
                    }

                    message.contentDisposition.delete();

                    req.end( message );
                } );
            }

            return result( 200 );
        }
    };
