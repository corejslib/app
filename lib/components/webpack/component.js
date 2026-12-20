import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import File from "#core/file";
import Message from "#core/message";

const CACHE_REVALIDATE = "public, max-age=1",
    CACHE_FOREVER = "public, max-age=31536000";

export default Super =>
    class extends Super {

        // protected
        async _checkEnabled () {
            return Boolean( this.config.locations );
        }

        async _init () {
            for ( const [ locationName, directoryName ] of Object.entries( this.config.locations ) ) {
                const location = path.posix.join( "/", locationName, "/" ),
                    directory = path.resolve( path.dirname( fileURLToPath( this.app.location ) ), directoryName ),
                    indexPath = path.join( directory, "index.html" ),
                    existsCache = new Map();

                this.app.publicHttpServer.get( `${ location }*`, async req => {
                    const relativePath = req.path.slice( location.length ) || "index.html";

                    if ( relativePath.includes( "\0" ) || relativePath.includes( "\\" ) ) {
                        return req.end( 404 );
                    }

                    const isIndex = relativePath === "index.html",
                        isRootFile = !relativePath.includes( "/" );

                    let filePath = indexPath,
                        isExists = true;

                    if ( relativePath.endsWith( "/" ) ) {
                        isExists = false;
                    }
                    else if ( !isIndex ) {
                        filePath = path.resolve( directory, relativePath );

                        // path traversal protection
                        if ( !filePath.startsWith( directory + path.sep ) ) {
                            return req.end( 404 );
                        }

                        isExists = existsCache.get( filePath );

                        if ( isExists == null ) {
                            try {
                                const stat = await fs.promises.stat( filePath );

                                isExists = stat.isFile();

                                existsCache.set( filePath, isExists );
                            }
                            catch {
                                isExists = false;
                            }
                        }
                    }

                    let cacheControl;

                    // static file exists
                    if ( isExists ) {

                        // index.html or file at the root directory: must revalidate, other files: cache forever
                        cacheControl = isIndex || isRootFile
                            ? CACHE_REVALIDATE
                            : CACHE_FOREVER;
                    }

                    // return index.html for the history router
                    else if ( this.config.historyApiFallback && req.headers.accept.contentTypes?.has( "text/html" ) ) {
                        cacheControl = CACHE_REVALIDATE;
                        filePath = indexPath;
                    }
                    else {
                        return req.end( 404 );
                    }

                    const message = new Message( {
                        "headers": {
                            "cache-control": cacheControl,
                        },
                        "body": new File( {
                            "path": filePath,
                        } ),
                    } );

                    message.contentDisposition.delete();

                    req.end( message );
                } );
            }

            return result( 200 );
        }
    };
