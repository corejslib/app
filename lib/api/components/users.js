import crypto from "node:crypto";
import fetch from "#core/fetch";
import Component from "#lib/api/component";
import constants from "#lib/constants";

const GOOGLE_CERTS_URL = "https://www.googleapis.com/oauth2/v3/certs",
    GOOGLE_CERTS_TTL = 3_600_000,
    GOOGLE_ISSUERS = new Set( [ "accounts.google.com", "https://accounts.google.com" ] );

export default class extends Component {
    #googleKeys;
    #googleKeysExpires = 0;

    // public
    async authenticateUserPassword ( email, password, { dbh } = {} ) {
        if ( password == null || password === "" ) return;

        password = password + "";

        return this.#authenticateUser( email, { password, dbh } );
    }

    async authenticateUserOauth ( { oauthProvider, oauthCode, oauthRedirectUrl, oauthIdToken, dbh } ) {
        const res = await this.#oauth( { oauthProvider, oauthCode, oauthRedirectUrl, oauthIdToken } );
        if ( !res.ok ) return;

        return this.#authenticateUser( res.data.email, { dbh } );
    }

    async createUser ( email, { password, enabled, locale, root, roles, parentUserId, dbh } = {} ) {
        dbh ||= this.dbh;

        return dbh.begin( async dbh => {
            const user = await this.app.users.createUser( email, {
                password,
                enabled,
                locale,
                root,
                dbh,
            } );

            if ( !user.ok ) return user;

            // add user roles
            if ( !root && roles?.length ) {
                const res = await this.app.acl.addAclUser( constants.mainAclId, user.data.id, { roles, parentUserId, dbh } );

                if ( !res.ok ) return res;
            }

            return user;
        } );
    }

    async createUserOauth ( { oauthProvider, oauthCode, oauthRedirectUrl, oauthIdToken, password, enabled, locale }, options ) {
        const res = await this.#oauth( {
            oauthProvider,
            oauthCode,
            oauthRedirectUrl,
            oauthIdToken,
        } );
        if ( !res.ok ) return res;

        return this.createUser( res.data.email, {
            password,
            enabled,
            locale,
        } );
    }

    // private
    async #authenticateUser ( email, { password, dbh } = {} ) {
        const user = await this.app.users.getUserByEmail( email.toLowerCase(), { dbh } );

        // user not found or disabled
        if ( !user?.isEnabled ) return;

        if ( password && !( await user.verifyPassword( password ) ) ) return;

        return user;
    }

    async #oauth ( { oauthProvider, oauthCode, oauthRedirectUrl, oauthIdToken } ) {
        let res;

        if ( oauthProvider === "google" ) {
            res = oauthIdToken
                ? await this.#oauthGoogleIdToken( oauthIdToken )
                : await this.#oauthGoogle( oauthCode, oauthRedirectUrl );
        }
        else if ( oauthProvider === "github" ) {
            res = await this.#oauthGitHub( oauthCode, oauthRedirectUrl );
        }
        else {
            res = result( [ 400, "Authorization provider is not supported" ] );
        }

        if ( !res.ok ) return res;

        if ( !res.data.email ) return result( [ 500, "OAuth error" ] );

        return res;
    }

    async #oauthGoogleIdToken ( oauthIdToken ) {
        try {
            const [ header, payload, signature ] = oauthIdToken.split( ".", 3 ),
                { alg, kid } = this.#decodeJwtPart( header );

            if ( alg !== "RS256" ) return result( [ 400, "OAuth error" ] );

            const key = await this.#getGoogleKey( kid );

            if ( !key ) return result( [ 400, "OAuth error" ] );

            const valid = crypto.verify( "RSA-SHA256", Buffer.from( `${ header }.${ payload }` ), crypto.createPublicKey( { key, "format": "jwk" } ), Buffer.from( signature, "base64url" ) );

            if ( !valid ) return result( [ 400, "OAuth error" ] );

            const claims = this.#decodeJwtPart( payload );

            if ( !GOOGLE_ISSUERS.has( claims.iss ) || claims.aud !== this.api.config.oauth.google.clientId || !( claims.exp > Date.now() / 1000 ) || claims.email_verified !== true ) {
                return result( [ 400, "OAuth error" ] );
            }

            return result( 200, claims );
        }
        catch ( e ) {
            return result.fromError( e );
        }
    }

    #decodeJwtPart ( value ) {
        return JSON.parse( Buffer.from( value, "base64url" ).toString() );
    }

    async #getGoogleKey ( kid ) {
        const key = this.#googleKeys?.find( key => key.kid === kid );

        if ( key && Date.now() < this.#googleKeysExpires ) return key;

        const res = await fetch( GOOGLE_CERTS_URL );
        if ( !res.ok ) return;

        const { keys } = await res.json();

        this.#googleKeys = keys;
        this.#googleKeysExpires = Date.now() + GOOGLE_CERTS_TTL;

        return keys.find( key => key.kid === kid );
    }

    async #oauthGoogle ( oauthCode, oauthRedirectUrl ) {
        try {
            let res = await fetch( "https://oauth2.googleapis.com/token", {
                "method": "POST",
                "headers": {
                    "content-type": "application/x-www-form-urlencoded",
                },
                "body": new URLSearchParams( {
                    "client_id": this.api.config.oauth.google.clientId,
                    "client_secret": this.api.config.oauth.google.clientSecret,
                    "redirect_uri": oauthRedirectUrl,
                    "code": oauthCode,
                    "grant_type": "authorization_code",
                } ),
            } );
            if ( !res.ok ) return res;

            var data = await res.json();
            if ( !data?.access_token ) return result( [ 500, "OAuth error" ] );

            res = await fetch( "https://www.googleapis.com/oauth2/v1/userinfo", {
                "headers": {
                    "authorization": "Bearer " + data.access_token,
                },
            } );

            if ( res.ok ) {
                data = await res.json();
            }
            else {
                return res;
            }

            return result( 200, data );
        }
        catch ( e ) {
            return result.fromError( e );
        }
    }

    async #oauthGitHub ( oauthCode, oauthRedirectUrl ) {
        try {
            var res = await fetch( "https://github.com/login/oauth/access_token", {
                "method": "POST",
                "headers": {
                    "content-type": "application/x-www-form-urlencoded",
                    "accept": "application/json",
                },
                "body": new URLSearchParams( {
                    "client_id": this.api.config.oauth.github.clientId,
                    "client_secret": this.api.config.oauth.github.clientSecret,
                    "redirect_uri": oauthRedirectUrl,
                    "code": oauthCode,
                } ),
            } );
            if ( !res.ok ) return res;

            var data = await res.json();
            if ( !data?.access_token ) return result( [ 500, "OAuth error" ] );

            res = await fetch( "https://api.github.com/user", {
                "headers": {
                    "authorization": "Bearer " + data.access_token,
                    "accept": "application/json",
                },
            } );
            if ( !res.ok ) return res;

            data = await res.json();

            return result( 200, data );
        }
        catch ( e ) {
            return result.fromError( e );
        }
    }
}
