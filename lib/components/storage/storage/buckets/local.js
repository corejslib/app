import fs from "node:fs";
import path from "node:path";
import File from "#core/file";
import { pathExists } from "#core/fs";
import Range from "#core/range";
import stream from "#core/stream";
import StreamSlicer from "#core/stream/slicer";
import { TmpFile } from "#core/tmp";
import Bucket from "../bucket.js";

export default class extends Bucket {
    #path;

    constructor ( buckets, location ) {
        super( buckets, location );

        this.#path = path.join( this.storage.app.env.dataDir, this.storage.config.location );
    }

    // public
    async init () {
        return result( 200 );
    }

    async imageExists ( image, { dbh } = {} ) {
        return pathExists( this.#buildImagePath( image.path ) );
    }

    async deleteImage ( image, { dbh } = {} ) {
        try {
            const imagePath = this.#buildImagePath( image.path );

            await fs.promises.rm( imagePath, {
                "force": true,
            } );

            // remove dir, if empty
            await fs.promises.rmdir( path.dirname( imagePath ) ).catch( e => {} );

            return result( 299 );
        }
        catch ( e ) {
            return result.fromError( e, { "log": false } );
        }
    }

    // protected
    async _uploadImage ( image, message, { encrypt, dbh } = {} ) {
        const imagePath = this.#buildImagePath( image.path );

        try {
            await fs.promises.mkdir( path.dirname( imagePath ), {
                "recursive": true,
            } );

            await using tmpFile = new TmpFile();

            // streams are closed on block exit, before rename
            {
                await using readStream = await message.createBodyStream(),
                    writeStream = fs.createWriteStream( tmpFile.path );

                if ( encrypt ) {
                    await stream.promises.pipeline( await this.app.crypto.encrypt( readStream ), writeStream );
                }
                else {
                    await stream.promises.pipeline( readStream, writeStream );
                }
            }

            // atomically replace the target file
            await fs.promises.rename( tmpFile.path, imagePath );

            return result( 200 );
        }
        catch ( e ) {
            return result.fromError( e, { "log": false } );
        }
    }

    async _getBuffer ( file, { dbh } = {} ) {
        try {
            const buffer = await fs.promises.readFile( this.#buildImagePath( file.imagePath ) );

            return result( 200, buffer );
        }
        catch ( e ) {
            return result.fromError( e, { "log": false } );
        }
    }

    async _getStream ( file, { range, dbh } = {} ) {
        range = Range.new( range ).createRange( {
            "contentLength": file.size,
        } );

        file = new File( {
            "path": this.#buildImagePath( file.imagePath ),
        } );

        try {
            if ( file.isEncrypted ) {
                return result(
                    200,
                    stream.pipeline(

                        //
                        await this.app.crypto.decrypt( file.stream() ),
                        new StreamSlicer( range ),
                        e => {}
                    )
                );
            }
            else {
                return result(
                    200,
                    file.stream( {
                        range,
                    } )
                );
            }
        }
        catch ( e ) {
            return result.fromError( e );
        }
    }

    // private
    #buildImagePath ( imagePath ) {
        return path.join( this.#path, imagePath );
    }
}
