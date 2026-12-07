export default class ApiInstance {
    #api;

    constructor ( api ) {
        this.#api = api;
    }

    // propertirs
    async init () {
        return this._init();
    }

    async start () {
        return this._start();
    }

    get app () {
        return this.#api.app;
    }

    get api () {
        return this.#api;
    }

    get dbh () {
        return this.#api.app.dbh;
    }

    // protected
    async _init () {
        return result( 200 );
    }

    async _start () {
        return result( 200 );
    }

    async _read ( ctx, query, { options, summaryQuery, dbh } = {} ) {
        dbh ||= this.dbh;

        return dbh.read( query, {
            summaryQuery,
            "orderBy": options.order_by ?? ctx?.method.readDefaultOrderBy,
            "offset": options.offset,
            "limit": options.limit,
            ...ctx.method.readLimit,
        } );
    }
}
